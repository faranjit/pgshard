# Terraform: one k3s node on AWS

This directory makes the cloud environment for pgshard: one EC2 node in its own
VPC, running a single-node k3s server. Nothing reaches the node from the
internet. Shell and kubectl go through AWS Systems Manager (SSM) Session Manager.

## What it makes

All in `eu-central-1` by default (`region` variable), tagged `project=pgshard`
and `managed-by=terraform`:

- A VPC (`10.40.0.0/16`) with one public subnet (`10.40.1.0/24`), an internet
  gateway and a route table. The node needs a public IPv4 for outbound traffic
  because there is no NAT gateway.
- A security group with no inbound rules and all outbound.
- An IAM role with only `AmazonSSMManagedInstanceCore`, and its instance profile.
- One t3.medium node: Ubuntu 24.04, 50 GB gp3 encrypted root volume, IMDSv2
  only with hop limit 1, `standard` CPU credits.
- k3s, installed by user data on first boot: version and installer hash pinned
  in `node.tf`, Traefik and ServiceLB disabled.

The state lives in an S3 bucket that you make by hand once (see below).
`terraform destroy` does not remove it.

## Cost

About 43 USD a month with the node always on (Frankfurt, on-demand, December
2026): t3.medium ~35 USD, 50 GB gp3 ~5 USD, one public IPv4 ~3.65 USD.

A stopped node costs only its volume, about 0.16 USD a day. To stop and start it:

```sh
aws ec2 stop-instances --instance-ids "$(terraform output -json instance_ids | jq -r '.[0]')"
aws ec2 start-instances --instance-ids "$(terraform output -json instance_ids | jq -r '.[0]')"
```

## Prerequisites

- Terraform 1.17 (`versions.tf`).
- AWS CLI v2 with a profile that may create VPC, EC2 and IAM resources.
- The Session Manager plugin for the AWS CLI
  (`session-manager-plugin --version` prints a version).
- `kubectl` within one minor version of the k3s pin in `node.tf`.
- `jq`.

Every command below runs in this directory with your profile set:

```sh
cd deploy/terraform
export AWS_PROFILE=<your-profile>
export AWS_REGION=eu-central-1    # the region variable; the aws commands below use it
```

## State bucket (once per account)

Make a bucket for the state, in the same region as the backend in `versions.tf`.
Include the account id so the name is unique:

```sh
BUCKET=pgshard-tfstate-<account-id>
aws s3api create-bucket --bucket "$BUCKET" --region eu-central-1 \
  --create-bucket-configuration LocationConstraint=eu-central-1
aws s3api put-bucket-versioning --bucket "$BUCKET" \
  --versioning-configuration Status=Enabled
aws s3api put-public-access-block --bucket "$BUCKET" \
  --public-access-block-configuration \
  BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
```

Versioning keeps every old state, so a broken apply can be rolled back. Expire
old versions after 90 days, and clean up uploads that never finished:

```sh
aws s3api put-bucket-lifecycle-configuration --bucket "$BUCKET" \
  --lifecycle-configuration '{"Rules":[{"ID":"expire-old-state","Status":"Enabled","Filter":{},
  "NoncurrentVersionExpiration":{"NoncurrentDays":90},
  "AbortIncompleteMultipartUpload":{"DaysAfterInitiation":7}}]}'
```

The state holds resource ids and the rendered user data. Refuse any access that
is not over TLS:

```sh
aws s3api put-bucket-policy --bucket "$BUCKET" --policy '{"Version":"2012-10-17",
  "Statement":[{"Sid":"DenyInsecureTransport","Effect":"Deny","Principal":"*","Action":"s3:*",
  "Resource":["arn:aws:s3:::'"$BUCKET"'","arn:aws:s3:::'"$BUCKET"'/*"],
  "Condition":{"Bool":{"aws:SecureTransport":"false"}}}]}'
```

New buckets are encrypted with SSE-S3 by default. Then point Terraform at it:

```sh
cp backend.hcl.example backend.hcl    # set bucket = "<your bucket>"
terraform init -backend-config=backend.hcl
```

`backend.hcl` is gitignored. Locking uses a lock file in the bucket
(`use_lockfile`), so no DynamoDB table is needed.

## Apply

```sh
terraform plan
terraform apply
```

The node is ready about two minutes after apply. Check that k3s installed:
open a shell (next section) and run `cloud-init status`. It should say `done`.
If it says `error`, the reason is at the end of `/var/log/cloud-init-output.log`.

## Shell on the node

```sh
eval "$(terraform output -json ssm_shell | jq -r '.[0]')"
```

Right after boot this can fail with `TargetNotConnected` until the SSM agent
registers. Wait a minute and try again. The session starts in `sh`; run
`exec bash` for history and line editing. Use `sudo` for k3s commands, for
example `sudo k3s kubectl get nodes`. `exit` ends the session.

## kubectl from your laptop

You need two laptop terminals, A and B, both in this directory with
`AWS_PROFILE` set.

1. **Copy the kubeconfig (once per node).** In terminal A, open a shell on the
   node (see above) and print the kubeconfig:

   ```sh
   sudo cat /etc/rancher/k3s/k3s.yaml
   ```

   Paste the output into `~/.kube/pgshard.yaml` on your laptop, then run
   `chmod 600 ~/.kube/pgshard.yaml`. It holds an admin client certificate:
   keep it out of git and chats. Its server is already `https://127.0.0.1:6443`,
   which is where the tunnel listens. Copy it again after the node is replaced,
   because a new node has a new cluster CA.

   Then type `exit` to leave the node shell, so terminal A is back on your
   laptop. If you started `bash` without `exec`, type `exit` twice.

2. **Open the tunnel.** In terminal B, and leave it running:

   ```sh
   eval "$(terraform output -json ssm_kubectl_tunnel | jq -r '.[0]')"
   ```

   It forwards local port 6443 on your laptop to the k3s API on the node. Wait
   for `Waiting for connections...`.

3. **Use kubectl.** In terminal A, on your laptop:

   ```sh
   export KUBECONFIG=~/.kube/pgshard.yaml
   kubectl version     # Server Version: v1.37.3+k3s1
   kubectl get nodes   # one node, Ready
   ```

   If the server version is not the k3s one, `KUBECONFIG` is not set in this
   terminal and kubectl is talking to another cluster. Ctrl+C in terminal B
   closes the tunnel.

## Change the k3s version or the AMI

User data runs only on a node's first boot. After changing `k3s_version` and
`k3s_install_sh_sha256` in `node.tf`, or `ami_id`, replace the node on purpose:

```sh
terraform apply -replace='aws_instance.node[0]'
```

A plain `apply` after a user data change only stops and starts the node; the new
script does not run.

## Destroy

```sh
terraform destroy
```

This removes everything above. It keeps the state bucket and the state in it.
To check nothing tagged is left:

```sh
aws resourcegroupstaggingapi get-resources --tag-filters Key=project,Values=pgshard
```

This list lags behind deletes: it can show volumes, instances and rules for
hours after they are gone. Check anything it lists directly, for example
`aws ec2 describe-volumes --volume-ids <id>` should say `InvalidVolume.NotFound`,
and a terminated instance shows `terminated` or is not returned at all.

## Limits

- One node. Proxy, shards and agents stop together when it does.
- Data on the node (k3s local-path volumes) is lost when the node is replaced
  or destroyed.
- `node_count` above 1 makes separate single-node clusters, not one cluster.
  Only 1 is tested.
- The public IPv4 changes when the node is stopped and started. Nothing uses it
  directly; SSM finds the node by instance id.
