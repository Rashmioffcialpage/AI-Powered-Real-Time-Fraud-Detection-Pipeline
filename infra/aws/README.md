# AWS deployment (Terraform)

Provisions the managed AWS services the main README's Kubernetes section
recommends in place of the demo-grade in-cluster ones — see
[TECHNICAL_DECISIONS.md #9](../../TECHNICAL_DECISIONS.md#9-demo-grade-in-cluster-postgresrediskafka-not-managed-services-by-default):

| Resource | Replaces |
|---|---|
| EKS cluster + managed node group | — (the cluster itself) |
| RDS PostgreSQL | `infra/k8s/02-postgres.yaml` StatefulSet |
| ElastiCache Redis | `infra/k8s/03-redis.yaml` Deployment |
| 3× ECR repository | the placeholder `rashmioffcialpage/*:latest` images |

Kafka is deliberately **not** provisioned here — the README's production
note is to run it via the Strimzi operator on the EKS cluster this module
creates, not as a separate managed AWS service (no fully-managed
Kafka-compatible option is provisioned by default; swap in Amazon MSK here
if you'd rather not run Strimzi).

This directory provisions infrastructure only. The application workloads
stay exactly the plain manifests in `infra/k8s/` — apply them with
`kubectl` after this Terraform run, so the same YAML works unmodified
against both local kind/minikube and this EKS cluster.

## ⚠️ Before you run this

- **This costs real money** — NAT gateway, EKS control plane, RDS, and
  ElastiCache are all billed hourly even at the smallest sizes here.
  `terraform destroy` when you're done evaluating it.
- Nothing in this repo runs `terraform apply` for you. Review every
  resource below and the plan output first.
- Requires an AWS account, credentials configured (`aws configure` /
  `AWS_PROFILE`), and Terraform ≥ 1.5.

## Usage

```bash
cd infra/aws
terraform init

# never pass a real password as a CLI arg (shell history); export it instead
export TF_VAR_db_password='replace-with-a-generated-secret'

terraform plan
terraform apply

# point kubectl at the new cluster
$(terraform output -raw configure_kubectl)

# apply the application manifests (same YAML as the local docs)
kubectl apply -f ../k8s/00-namespace.yaml
kubectl create configmap postgres-init-sql \
  --from-file=../sql/init.sql \
  -n fraud-detection --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f ../k8s/
```

Update `platform-config`'s `DATABASE_URL`/`REDIS_URL` (`infra/k8s/01-config.yaml`)
to the `terraform output rds_endpoint` / `redis_endpoint` values, and push
images to the ECR repos in `terraform output ecr_repository_urls` instead
of a placeholder Docker Hub namespace, before applying the app manifests
for real.

## Teardown

```bash
terraform destroy
```
