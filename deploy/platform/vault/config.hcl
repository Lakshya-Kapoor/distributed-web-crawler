# Single-node Vault with file storage. Initialised and unsealed by Ansible (role vault_bootstrap).
storage "file" {
  path = "/vault/file"
}

listener "tcp" {
  address     = "0.0.0.0:8200"
  tls_disable = true   # reachable on 127.0.0.1 only (see docker-compose.yml)
}

api_addr      = "http://127.0.0.1:8200"
ui            = true
disable_mlock = true
