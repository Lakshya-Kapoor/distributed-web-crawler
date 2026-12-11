// CI/CD pipeline: GitHub push -> tests -> versioned images on Docker Hub -> Kubernetes rolling update.
// Jenkins setup (credentials, job, webhook): docs/JENKINS_SETUP.md

DEPLOYMENTS = [api: 'api', scheduler: 'scheduler', worker: 'crawler-worker', testsite: 'testsite', frontend: 'frontend']
ALL_SERVICES = ['api', 'scheduler', 'worker', 'testsite', 'frontend', 'migrate']

def dockerfileFor(String svc) {
    return svc == 'migrate' ? 'db/Dockerfile' : "services/${svc}/Dockerfile"
}

pipeline {
    agent any

    triggers {
        githubPush()
    }

    options {
        timestamps()
        disableConcurrentBuilds()
        buildDiscarder(logRotator(numToKeepStr: '30'))
        timeout(time: 60, unit: 'MINUTES')
    }

    parameters {
        booleanParam(name: 'FORCE_ALL', defaultValue: false, description: 'Rebuild and redeploy every service')
        booleanParam(name: 'SKIP_INTEGRATION', defaultValue: false, description: 'Skip the Compose-based integration suite')
    }

    environment {
        REGISTRY = 'lakshyakapoor'
        VAULT_URL = 'http://127.0.0.1:8200'
        KUBECONFIG = '/var/lib/jenkins/.kube/config'
        DOCKER_BUILDKIT = '1'
        TRIVY_IMAGE = 'aquasec/trivy:0.75.0'
    }

    stages {
        stage('Checkout') {
            steps {
                checkout scm
                script {
                    env.SHORT_SHA = sh(returnStdout: true, script: 'git rev-parse --short=7 HEAD').trim()
                    env.TAG = "${env.BUILD_NUMBER}-${env.SHORT_SHA}"
                    currentBuild.displayName = "#${env.BUILD_NUMBER} ${env.SHORT_SHA}"
                }
                sh 'mkdir -p reports && rm -f reports/*'
            }
        }

        stage('Detect changes') {
            steps {
                script {
                    def base = params.FORCE_ALL ? '' : (env.GIT_PREVIOUS_SUCCESSFUL_COMMIT ?: '')
                    def out = sh(returnStdout: true, script: "ci/changed-services.sh '${base}'").trim()
                    env.SERVICES = out
                    env.COMMON_CHANGED = sh(returnStatus: true,
                        script: "[ -z '${base}' ] || git diff --name-only '${base}' HEAD | grep -q '^libs/common/'") == 0 ? 'true' : 'false'
                    echo "Image tag: ${env.TAG}"
                    echo "Services to build: ${out ?: '(none - config/deploy-only change)'}"
                }
            }
        }

        stage('Unit tests') {
            steps {
                script {
                    def suites = [:]
                    if (env.COMMON_CHANGED == 'true') {
                        suites['common'] = { sh 'docker build --target test -f libs/common/Dockerfile .' }
                    }
                    env.SERVICES.tokenize(' ').findAll { it != 'migrate' }.each { svc ->
                        suites[svc] = { sh "docker build --target test -f ${dockerfileFor(svc)} ." }
                    }
                    if (suites) {
                        parallel suites
                    } else {
                        echo 'No code changes to test'
                    }
                }
            }
        }

        stage('Integration tests') {
            when {
                expression { !params.SKIP_INTEGRATION && env.SERVICES.tokenize(' ').any { it in ['api', 'scheduler', 'worker', 'migrate'] } }
            }
            steps {
                sh "ci/integration-tests.sh ci-${env.BUILD_NUMBER}"
            }
            post {
                always {
                    junit allowEmptyResults: true, testResults: 'reports/integration.xml'
                }
            }
        }

        stage('Build images') {
            when { expression { env.SERVICES } }
            steps {
                script {
                    def builds = [:]
                    env.SERVICES.tokenize(' ').each { svc ->
                        builds[svc] = {
                            sh "docker build --build-arg VERSION=${env.TAG} -f ${dockerfileFor(svc)} -t ${env.REGISTRY}/crawler-${svc}:${env.TAG} ."
                        }
                    }
                    parallel builds
                }
            }
        }

        stage('Image scan') {
            when { expression { env.SERVICES } }
            steps {
                script {
                    env.SERVICES.tokenize(' ').each { svc ->
                        // Report only: findings are archived, the build is not failed on them.
                        sh """
                            docker run --rm -v /var/run/docker.sock:/var/run/docker.sock -v trivy-cache:/root/.cache \
                              ${env.TRIVY_IMAGE} image --quiet --scanners vuln --severity HIGH,CRITICAL --exit-code 0 \
                              ${env.REGISTRY}/crawler-${svc}:${env.TAG} > reports/trivy-${svc}.txt 2>&1 || true
                        """
                    }
                }
            }
        }

        stage('Push to Docker Hub') {
            when { expression { env.SERVICES } }
            steps {
                withCredentials([usernamePassword(credentialsId: 'dockerhub-creds', usernameVariable: 'DH_USER', passwordVariable: 'DH_TOKEN')]) {
                    sh 'echo "$DH_TOKEN" | docker login -u "$DH_USER" --password-stdin'
                }
                script {
                    env.SERVICES.tokenize(' ').each { svc ->
                        sh "docker push ${env.REGISTRY}/crawler-${svc}:${env.TAG}"
                    }
                }
            }
            post {
                always { sh 'docker logout || true' }
            }
        }

        stage('Deploy to Kubernetes') {
            steps {
                // Database credentials come from HashiCorp Vault, never from the repository.
                withVault(configuration: [vaultUrl: env.VAULT_URL, vaultCredentialId: 'vault-approle', engineVersion: 2],
                          vaultSecrets: [[path: 'secret/crawler/postgres', secretValues: [[envVar: 'POSTGRES_PASSWORD', vaultKey: 'password']]]]) {
                    sh '''
                        kubectl -n crawler create secret generic crawler-secrets \
                          --from-literal=POSTGRES_PASSWORD="$POSTGRES_PASSWORD" --dry-run=client -o yaml | kubectl apply -f -
                    '''
                }
                script {
                    def built = env.SERVICES.tokenize(' ')
                    def tagEnv = ['api', 'scheduler', 'worker', 'testsite', 'frontend'].collect { svc ->
                        "TAG_${svc.toUpperCase()}=${built.contains(svc) ? env.TAG : 'keep'}"
                    }
                    tagEnv << "TAG_MIGRATE=${built.contains('migrate') ? env.TAG : 'skip'}"
                    env.DEPLOY_STARTED = 'true'
                    withEnv(tagEnv) {
                        sh 'deploy/k8s/deploy.sh'
                    }
                }
            }
        }

        stage('Smoke test') {
            steps {
                script {
                    def built = env.SERVICES.tokenize(' ')
                    def expect = []
                    if (built.contains('api')) { expect << "EXPECT_API_VERSION=${env.TAG}" }
                    if (built.contains('frontend')) { expect << "EXPECT_FRONTEND_VERSION=${env.TAG}" }
                    withEnv(expect) {
                        sh 'deploy/k8s/smoke-test.sh'
                    }
                }
            }
        }
    }

    post {
        failure {
            script {
                if (env.DEPLOY_STARTED == 'true') {
                    def built = (env.SERVICES ?: '').tokenize(' ').findAll { DEPLOYMENTS.containsKey(it) }
                    built.each { svc ->
                        sh "kubectl -n crawler rollout undo deployment/${DEPLOYMENTS[svc]} || true"
                    }
                    echo "Rolled back: ${built}"
                }
            }
        }
        always {
            archiveArtifacts artifacts: 'reports/**', allowEmptyArchive: true
            // Keep the host tidy: drop this build's local images (they are on Docker Hub) and dangling layers.
            sh """
                for s in ${ALL_SERVICES.join(' ')}; do docker rmi ${env.REGISTRY}/crawler-\$s:${env.TAG} >/dev/null 2>&1 || true; done
                docker image prune -f >/dev/null 2>&1 || true
            """
        }
    }
}
