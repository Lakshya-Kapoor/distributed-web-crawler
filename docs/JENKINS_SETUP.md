# Jenkins setup

Jenkins runs as a host service (`jenkins` user) and deploys to minikube with a namespace-scoped
ServiceAccount. Most of the setup is automated by Ansible; this page lists the one-time steps.

## 1. Provision the host (once, needs sudo)

```bash
cd deploy/ansible
ansible-galaxy collection install -r requirements.yml   # already present with the full ansible package
ansible-playbook site.yml -K
```

This installs kubectl/helm/minikube, starts the cluster, installs KEDA, creates the `crawler`
namespace, gives Jenkins a scoped kubeconfig (`/var/lib/jenkins/.kube/config`), starts ELK + Vault,
stores the database password in Vault and writes a read-only Vault AppRole for Jenkins to
`deploy/ansible/files/jenkins-approle.json` (gitignored, mode 0600).

The Ansible Vault password lives in `deploy/ansible/.vault_pass` (gitignored). Keep a copy somewhere safe.

## 2. Credentials in Jenkins

| ID | Kind | Purpose |
|---|---|---|
| `github-creds` | Username + token | checkout (already created) |
| `dockerhub-creds` | Username + access token | push images (already created) |
| `vault-approle` | Vault App Role Credential | read `secret/crawler/postgres` at deploy time |

`vault-approle` can be created either way:

- **Automatically**: put an admin user and API token (Jenkins → your user → Security → API Token) in the
  encrypted vars file and run the `jenkins` tag:
  ```bash
  cd deploy/ansible
  ansible-vault edit group_vars/all/vault.yml   # add vault_jenkins_admin_user / vault_jenkins_api_token
  ansible-playbook site.yml --tags jenkins -K
  ```
  This also creates the pipeline job (step 3).
- **Manually**: Manage Jenkins → Credentials → System → Global → Add credentials → *Vault App Role
  Credential*, ID `vault-approle`, path `approle`, Role ID / Secret ID from
  `deploy/ansible/files/jenkins-approle.json`.

## 3. Pipeline job (if not created by Ansible)

New Item → `distributed-crawler` → Pipeline:

- Build Triggers: **GitHub hook trigger for GITScm polling**
- Pipeline: *Pipeline script from SCM* → Git → `https://github.com/Lakshya-Kapoor/distributed-web-crawler.git`,
  credentials `github-creds`, branch `*/main`, script path `Jenkinsfile`.

The GitHub webhook (`https://<ngrok-domain>/github-webhook/`, push events) is already configured.

## What a build does

1. Checkout, tag = `<build>-<short sha>`
2. Detect changed services (`ci/changed-services.sh`) - only those are tested, built and redeployed
3. Unit tests in each service's Docker `test` stage (parallel)
4. Integration tests on a throw-away Compose stack (`ci/integration-tests.sh`)
5. Build images, Trivy scan (report archived), push to Docker Hub
6. Database password from Vault → Kubernetes Secret; `deploy/k8s/deploy.sh` (data tier → migrations → rolling update)
7. Smoke test through the ingress (`deploy/k8s/smoke-test.sh`) - checks the new version is live
8. On failure after deploy: `kubectl rollout undo` for the changed deployments
