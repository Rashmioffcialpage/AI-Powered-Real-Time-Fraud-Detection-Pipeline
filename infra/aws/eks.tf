# EKS cluster the existing infra/k8s/*.yaml manifests apply onto directly —
# this module only provisions the cluster + node group; the fraud-detection
# workloads themselves stay as plain manifests (kubectl apply -f infra/k8s/),
# not re-expressed in Terraform, so the local Docker Compose and EKS paths
# apply the exact same YAML.

module "eks" {
  source  = "terraform-aws-modules/eks/aws"
  version = "~> 20.0"

  cluster_name    = var.cluster_name
  cluster_version = "1.29"

  vpc_id     = module.vpc.vpc_id
  subnet_ids = module.vpc.private_subnets

  cluster_endpoint_public_access = true

  eks_managed_node_groups = {
    default = {
      instance_types = var.eks_node_instance_types
      desired_size   = var.eks_node_desired_size
      min_size       = var.eks_node_min_size
      max_size       = var.eks_node_max_size
    }
  }

  # aws-efs-csi-driver is required for the model-artifact ReadWriteMany PVC
  # (README: "Model artifacts live on a ReadWriteMany PVC") — add-on
  # enabled here so `fraud-training`'s shared volume works out of the box.
  cluster_addons = {
    coredns                = {}
    kube-proxy             = {}
    vpc-cni                = {}
    aws-efs-csi-driver     = {}
  }

  tags = {
    Environment = var.environment
  }
}
