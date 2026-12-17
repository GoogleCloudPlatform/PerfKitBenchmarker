# Copyright 2015 PerfKitBenchmarker Authors. All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Module containing flags applicable across benchmark run on AWS."""

from typing import Any

from absl import flags


flags.DEFINE_string(
    'aws_user_name',
    '',
    'This determines the user name that Perfkit will '
    'attempt to use. Defaults are OS specific.',
)
flags.DEFINE_integer(
    'aws_provisioned_iops',
    None,
    'IOPS for Provisioned IOPS (SSD) volumes in AWS.',
)
flags.DEFINE_integer(
    'aws_provisioned_throughput',
    None,
    'Provisioned throughput (MB/s) for (SSD) volumes in AWS.',
)
AWS_EBS_CARD_COUNT = flags.DEFINE_integer(
    'aws_ebs_card_count', 1, 'The number of EBS cards per instance.'
)
AWS_NIC_QUEUE_COUNTS = flags.DEFINE_list(
    'aws_nic_queue_counts',
    None,
    'The queue count of each NIC, ordered by NIC device index.',
)
AWS_INSTANCE_BANDWIDTH_WEIGHTING = flags.DEFINE_enum(
    'aws_instance_bandwidth_weighting',
    None,
    ['vpc-1', 'ebs-1'],
    'The bandwidth weighting of each instance, increasing one of vpc and ebs'
    ' bandwidth at the expense of the other. Valid options are vpc-1, ebs-1.',
)
AWS_DISABLE_NON_PRIMARY_NIC_SOURCE_DEST_CHECK = flags.DEFINE_boolean(
    'aws_disable_non_primary_nic_source_dest_check',
    False,
    'Whether to disable the source-dest-check for non-primary NICs. This'
    ' prevents the AWS VPC fabric from dropping suspicious packets where ARP or'
    ' handshakes are not used.',
)
flags.DEFINE_string(
    'aws_dax_node_type',
    'dax.r4.large',
    'The node type used for creating AWS DAX cluster.',
)
flags.DEFINE_integer(
    'aws_dax_replication_factor',
    3,
    'The replication factor of AWS DAX cluster.',
)
flags.DEFINE_string(
    'aws_emr_loguri',
    None,
    'The log-uri parameter to pass to AWS when creating a '
    'cluster.  If not set, a bucket will be created.',
)
flags.DEFINE_integer(
    'aws_emr_job_wait_time',
    18000,
    'The time to wait for an EMR job to finish, in seconds',
)
AWS_EMR_APPLICATIONS = flags.DEFINE_list(
    'aws_emr_applications',
    ['Spark'],
    'List of applications to install on EMR.',
)
USE_AWS_SPOT_INSTANCES = flags.DEFINE_boolean(
    'aws_spot_instances',
    False,
    'Whether to use AWS spot instances for any AWS VMs.',
)
EKS_INSTALL_S3_CSI_ADDON = flags.DEFINE_boolean(
    'eks_install_s3_csi_addon',
    False,
    'Install AWS Mountpoint for Amazon S3 CSI Driver as an EKS managed addon '
    'during cluster post-create. Requires IAM permissions to be set up '
    'out-of-band (Pod Identity Association on the addon service account).',
)
K8S_INFERENCE_SERVER_S3_BUCKET = flags.DEFINE_string(
    'k8s_inference_server_s3_bucket',
    None,
    'The S3 bucket that has model data for inference server to use '
    '(mounted via the AWS Mountpoint S3 CSI Driver).',
)
K8S_INFERENCE_SERVER_S3_REGION = flags.DEFINE_string(
    'k8s_inference_server_s3_region',
    None,
    'AWS region of the S3 bucket referenced by '
    '--k8s_inference_server_s3_bucket. Required for the Mountpoint S3 CSI '
    'driver mount options.',
)
EKS_INSTALL_NEURON_DEVICE_PLUGIN = flags.DEFINE_boolean(
    'eks_install_neuron_device_plugin',
    False,
    'Install the AWS Neuron Device Plugin DaemonSet on the EKS cluster during '
    'post-create. Required so that pods can request the '
    'aws.amazon.com/neuron resource on Inferentia/Trainium nodes.',
)
flags.DEFINE_float(
    'aws_spot_price',
    None,
    'The spot price to bid for AWS spot instances. Defaults '
    'to on-demand price when left as None.',
)
flags.DEFINE_enum(
    'aws_spot_block_duration_minutes',
    None,
    ['60', '120', '180', '240', '300', '360'],
    'The required '
    'duration for the Spot Instances (also known as Spot blocks),'
    ' in minutes. This value must be a multiple of 60.',
)
flags.DEFINE_string('kops', 'kops', 'The path to the kops binary.')
flags.DEFINE_string(
    'aws_image_name_filter',
    None,
    'The filter to use when searching for an image for a VM. '
    'See usage details in aws_virtual_machine.py around '
    'IMAGE_NAME_FILTER.',
)
flags.DEFINE_string(
    'aws_image_name_regex',
    None,
    'The Python regex to use to further filter images for a '
    'VM. This applies after the aws_image_name_filter. See '
    'usage details in aws_virtual_machine.py around '
    'IMAGE_NAME_REGEX.',
)
AWS_PREPROVISIONED_DATA_BUCKET = flags.DEFINE_string(
    'aws_preprovisioned_data_bucket',
    None,
    'AWS bucket where pre-provisioned data has been copied. '
    'Requires --aws_ec2_instance_profile to be set.',
)
ELASTICACHE_NODE_TYPE = flags.DEFINE_string(
    'elasticache_node_type',
    'cache.m4.large',
    'The AWS cache node type to use for elasticache clusters.',
)
ELASTICACHE_FAILOVER_ZONE = flags.DEFINE_string(
    'elasticache_failover_zone', None, 'AWS elasticache failover zone'
)
flags.DEFINE_string(
    'aws_efs_token',
    None,
    'The creation token used to create the EFS resource. '
    'If the file system already exists, it will use that '
    'instead of creating a new one.',
)
flags.DEFINE_boolean(
    'aws_delete_file_system', True, 'Whether to delete the EFS file system.'
)
flags.DEFINE_enum(
    'efs_throughput_mode',
    'provisioned',
    ['provisioned', 'bursting'],
    'The throughput mode to use for EFS.',
)
flags.DEFINE_float(
    'efs_provisioned_throughput',
    1024.0,
    'The throughput limit of EFS (in MiB/s) when run in provisioned mode.',
)
flags.DEFINE_boolean(
    'provision_athena', False, 'Whether to provision the Athena database.'
)
flags.DEFINE_boolean(
    'teardown_athena', True, 'Whether to teardown the Athena database.'
)
flags.DEFINE_string(
    'athena_output_location_prefix',
    'athena-cli-results',
    'Prefix of the S3 bucket name for Athena Query Output. Suffix will be the '
    'region and the run URI, and the bucket will be dynamically created and '
    'deleted during the test.',
)
flags.DEFINE_string('eksctl', 'eksctl', 'Path to eksctl.')
flags.DEFINE_enum(
    'redshift_client_interface',
    'JDBC',
    ['JDBC'],
    'The Runtime Interface used when interacting with Redshift.',
)
flags.DEFINE_enum(
    'athena_client_interface',
    'JAVA',
    ['JAVA'],
    'The Runtime Interface used when interacting with Athena.',
)
flags.DEFINE_string('athena_query_timeout', '600', 'Query timeout in seconds.')
flags.DEFINE_string(
    'athena_workgroup',
    '',
    'Use athena workgroup to separate applications and choose '
    'execution configuration like the engine version.',
)
flags.DEFINE_boolean(
    'athena_metrics_collection',
    False,
    'Should the cloud watch metrics be collected for Athena query executions.',
)
flags.DEFINE_boolean(
    'athena_workgroup_delete',
    True,
    'Should the dedicated athena workgroups be deleted or kept alive for'
    ' investigations.',
)
flags.DEFINE_enum(
    'aws_credit_specification',
    None,
    ['CpuCredits=unlimited', 'CpuCredits=standard'],
    'Credit specification for burstable vms.',
)
flags.DEFINE_boolean(
    'aws_vm_hibernate',
    False,
    'Whether to hibernate(suspend) an aws vminstance.',
)
flags.DEFINE_string(
    'aws_glue_crawler_role',
    None,
    "Role's ARN to be used by the crawler. Must have policies that grant "
    'permission for using AWS Glue and read access to S3.',
)
flags.DEFINE_string(
    'aws_glue_job_role',
    None,
    "Role's ARN to be used by Glue Jobs. Must have policies that grant "
    'permission for using AWS Glue and read access to S3.',
)
flags.DEFINE_string(
    'aws_emr_serverless_role',
    None,
    "Role's ARN to be used by AWS EMR Serverless Jobs. Must have policies that "
    'grant AWS Serverless read & write S3 access.',
)
flags.DEFINE_integer(
    'aws_glue_crawler_sample_size',
    None,
    'Sets how many files will be crawled in each leaf directory. If left '
    'unset, all the files will be crawled. May range from 1 to 249.',
    1,
    249,
)
flags.DEFINE_boolean(
    'eks_install_alb_controller',
    False,
    'Whether to install AWS Load Balancer Controller in EKS Karpenter clusters'
    'Default value - do not install unless explicitly requested',
)
flags.DEFINE_integer(
    'eks_karpenter_limits_vcpu_per_node',
    2,
    'Assumed vCPUs per provisioned node when computing Karpenter NodePool '
    'limits.cpu on EKS (uses kubernetes_scale_num_nodes, this value, and 5% '
    'headroom; minimum limit 1000). Raise for larger EC2 instance shapes.',
)
flags.DEFINE_boolean(
    'eks_tune_vpc_cni_for_scale',
    False,
    'Tune aws-node DaemonSet warm-pool settings (WARM_ENI_TARGET=0, '
    'WARM_IP_TARGET=1, MINIMUM_IP_TARGET=1) after cluster creation. '
    'Required when scaling to thousands of nodes to prevent subnet IP '
    'exhaustion. Enable when running kubernetes_node_scale at large scale.',
)
flags.DEFINE_boolean(
    'eks_nvdp_tolerate_pkb_nodepool_taint',
    False,
    'When True, adds a NoSchedule toleration for the pkb_nodepool taint to '
    'the NVIDIA device plugin and node feature discovery worker DaemonSets '
    'in EKS Karpenter clusters.',
)
AWS_CAPACITY_BLOCK_RESERVATION_ID = flags.DEFINE_string(
    'aws_capacity_block_reservation_id',
    None,
    'Reservation id for capacity block.',
)
AWS_CREATE_DISKS_WITH_VM = flags.DEFINE_boolean(
    'aws_create_disks_with_vm',
    True,
    'Whether to create disks at VM creation time. Defaults to True.',
)
AWS_DISK_ENCRYPTION = flags.DEFINE_bool(
    'aws_disk_encryption',
    True,
    'Whether to encrypt EBS boot and data volumes on creation. Defaults to'
    ' True in PKB, while AWS EC2 defaults to unencrypted unless'
    ' account-level default encryption is enabled; pass'
    ' --noaws_disk_encryption to use the AWS default.',
)
# TODO(user): Create a spec for aurora.
AURORA_STORAGE_TYPE = flags.DEFINE_enum(
    'aws_aurora_storage_type',
    'aurora',
    ['aurora', 'aurora-iopt1'],
    'Aurora storage type to use, corresponds to different modes of billing. See'
    ' https://aws.amazon.com/rds/aurora/pricing/.',
)

AWS_AURORA_EXPRESS_CONFIGURATION = flags.DEFINE_boolean(
    'aws_aurora_express_configuration',
    False,
    'Whether to use express configuration for Aurora cluster creation.',
)
AWS_AURORA_SNAPSHOT_IDENTIFIER = flags.DEFINE_string(
    'aws_aurora_snapshot_identifier',
    None,
    'If supplied, restores the Aurora cluster from the specified DB cluster'
    ' snapshot identifier.',
)
AWS_EC2_INSTANCE_PROFILE = flags.DEFINE_string(
    'aws_ec2_instance_profile',
    None,
    'The instance profile to use for EC2 instances. '
    'Allows calling APIs on the instance.',
)
AWS_EKS_POD_IDENTITY_ROLE = flags.DEFINE_string(
    'aws_eks_pod_identity_role',
    None,
    'The IAM role to associate with the pod identity for EKS clusters.',
)

PCLUSTER_PATH = flags.DEFINE_string(
    'pcluster_path',
    'pcluster',
    'The path for the pcluster (parallel-cluster) utility.',
)

AWS_LUSTRE_COMPRESSION = flags.DEFINE_boolean(
    'aws_lustre_compression',
    False,
    'Whether or not to enable LZ4 compression for AWS lustre.',
)
AWS_S3_MOUNT_ENABLE_METADATA_CACHE = flags.DEFINE_boolean(
    'aws_s3_mount_enable_metadata_cache',
    False,
    'Whether to enable metadata cache for s3 mountpoint.',
)

AWS_RDS_DEDICATED_LOG_VOLUME = flags.DEFINE_boolean(
    'aws_rds_dedicated_log_volume',
    False,
    'Whether to use dedicated log volume for AWS RDS MySQL and MariaDB.',
)


@flags.multi_flags_validator(
    [
        AWS_PREPROVISIONED_DATA_BUCKET.name,
        AWS_EC2_INSTANCE_PROFILE.name,
        AWS_EKS_POD_IDENTITY_ROLE.name,
    ],
    message=(
        '--aws_ec2_instance_profile or --aws_eks_pod_identity_role must be '
        'set if --aws_preprovisioned_data_bucket is set.'
    ),
)
def _ValidatePreprovisionedDataAccess(flag_values: dict[str, Any]) -> bool:
  """Validates that an auth flag is set if preprovisioned data is used."""
  return bool(
      not flag_values[AWS_PREPROVISIONED_DATA_BUCKET.name]
      or flag_values[AWS_EC2_INSTANCE_PROFILE.name]
      or flag_values[AWS_EKS_POD_IDENTITY_ROLE.name]
  )


# MemoryDB Flags
MEMORYDB_NODE_TYPE = flags.DEFINE_string(
    'aws_memorydb_node_type',
    'db.r7g.large',
    'The AWS node type to use for MemoryDB clusters.',
)
MEMORYDB_FAILOVER_ZONE = flags.DEFINE_string(
    'aws_memorydb_failover_zone', None, 'AWS MemoryDB failover zone'
)

# DocumentDB Flags
AWS_DOCUMENTDB_CLUSTER_NAME = flags.DEFINE_string(
    'aws_documentdb_cluster_name',
    None,
    'The name of the documentdb cluster. This makes the resource user managed'
    ' and assumes the correct zone is passed in.',
)
AWS_DOCUMENTDB_INSTANCE_CLASS = flags.DEFINE_string(
    'aws_documentdb_instance_class',
    None,
    'The instance class to use for the documentdb cluster. Corresponds to the'
    ' --db-instance-class parameter for the create command.',
)
AWS_DOCUMENTDB_REPLICA_COUNT = flags.DEFINE_integer(
    'aws_documentdb_replica_count',
    0,
    'The number of replicas to use for the documentdb cluster.',
)
AWS_DOCUMENTDB_ZONES = flags.DEFINE_list(
    'aws_documentdb_zones',
    None,
    'The zones to use for the documentdb cluster.',
)
AWS_DOCUMENTDB_TLS = flags.DEFINE_bool(
    'aws_documentdb_tls',
    False,
    'Whether to enable TLS for the documentdb cluster.',
)
AWS_DOCUMENTDB_SNAPSHOT = flags.DEFINE_string(
    'aws_documentdb_snapshot',
    None,
    'If supplied, creates the DocumentDB instance from the snapshot.',
)
AWS_METADATA_HTTP_TOKENS = flags.DEFINE_enum(
    'aws_metadata_http_tokens',
    None,
    ['required', 'optional'],
    'The metadata http tokens state for the ec2 instance (IMDSv2).',
)

# AWS Batch Flags
flags.DEFINE_string(
    'aws_batch_compute_type',
    'FARGATE',
    'The compute type for AWS Batch. Options: FARGATE, EC2',
)
flags.DEFINE_string(
    'aws_batch_execution_role',
    None,
    'The IAM execution role ARN for Fargate tasks. '
    'If not specified, defaults to '
    'arn:aws:iam::{account}:role/ecsTaskExecutionRole.',
)
flags.DEFINE_string(
    'aws_batch_instance_profile',
    None,
    'The IAM instance profile ARN for EC2 container instances (EC2). If not'
    ' specified, defaults to'
    ' arn:aws:iam::{account}:instance-profile/ecsInstanceRole.',
)
