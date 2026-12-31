.. _cloud_kubernetes:

=====================
Running on Kubernetes
=====================

A ``cloud`` worker can also run jobs on a Kubernetes cluster. Each job becomes one
Kubernetes ``Job`` with one pod, which is the running container of the job. The same
worker type works on every cluster. This page describes the setup on Google Kubernetes
Engine (GKE) and on Amazon Elastic Kubernetes Service (EKS).
:ref:`cloud_kubernetes_other` lists what another cluster needs.

On Google Cloud and AWS, use Google Cloud Batch (:ref:`cloud_gcp`) or AWS Batch
(:ref:`cloud`) if you do not need Kubernetes. They have no cluster to manage and no
cluster fee.

This page builds on those guides. The bucket, the shared job folders, the container
images, and the ``Runner`` stay the same. Before you start:

* For GKE, do Part 1 of :ref:`cloud_gcp`.
* For EKS, do Part 1 of :ref:`cloud` and the **EC2 instance** tab of
  :ref:`cloud_runner_host`.

The commands run in two terminals. Cloud Shell (Google) and CloudShell (AWS) are in the
web browser. **On the VM** and **on the instance** mean a shell on the machine of the
``Runner``. This machine stops itself when it has no work. Start it and open the shell
from Cloud Shell or CloudShell. If the shell does not open, wait a minute and try again.
Type ``exit`` to go back to Cloud Shell or CloudShell, where Step 1 runs.

.. tab-set::
    :sync-group: cluster

    .. tab-item:: GKE
        :sync: gke

        .. code-block:: bash

            gcloud compute instances start jfr-runner --zone=us-central1-a
            gcloud compute ssh jfr-runner --zone=us-central1-a --tunnel-through-iap

    .. tab-item:: EKS
        :sync: eks

        .. code-block:: bash

            aws ec2 start-instances --instance-ids "$(aws cloudformation describe-stacks --stack-name jfr-lab --query "Stacks[0].Outputs[?OutputKey=='RunnerInstanceId'].OutputValue" --output text)" --query "StartingInstances[0].CurrentState.Name" --output text
            jfr_shell

.. warning::

    A cluster costs money until you delete it, also when no job runs. GKE and EKS
    both charge 0.10 USD per hour for a cluster. Google gives each billing account a
    monthly credit of 74.40 USD for this fee. On EKS, a small instance for the
    cluster itself also runs all the time. Delete the cluster when you do not need
    it (:ref:`cloud_kubernetes_delete`).

The jobs cost extra. The cluster starts a machine when a job needs it and deletes it
some minutes after its last job.

* On GKE, you pay for the CPU, memory, and disk space that each job requests. A job that
  selects a machine family or a GPU, as in Part 2, pays for the whole machine and a fee.
* On EKS, you pay for the machines and a fee. For CPU instances, the fee is about 12% of
  the On-Demand price, also for Spot instances. It is lower for GPU instances.

Part 1: One-time setup
======================

Step 1. Create the cluster
--------------------------

.. tab-set::
    :sync-group: cluster

    .. tab-item:: GKE
        :sync: gke

        In Cloud Shell, create an Autopilot cluster in the network of the ``Runner``
        VM. This takes about 10 minutes.

        .. code-block:: bash

            PROJECT=$(gcloud config get-value project) REGION=us-central1
            ACCOUNT=jfr-lab@$PROJECT.iam.gserviceaccount.com
            gcloud services enable container.googleapis.com
            for role in container.defaultNodeServiceAccount container.clusterViewer; do
              gcloud projects add-iam-policy-binding $PROJECT --member=serviceAccount:$ACCOUNT --role=roles/$role --condition=None > /dev/null
            done
            gcloud container clusters create-auto jfr-lab --region=$REGION --network=jfr-lab --subnetwork=jfr-lab --service-account=$ACCOUNT
            gcloud container clusters get-credentials jfr-lab --region=$REGION

        In Cloud Shell, create the namespace ``jfr``, which is the part of the cluster
        for the jobs, and the service account ``jfr-job``. Pods with this service account
        can read and write the bucket. The ``Runner`` gets edit rights only in this
        namespace. The cluster sees the account of the ``Runner`` as its email or as its
        ID, so the command names both.

        .. code-block:: bash

            PROJECT=$(gcloud config get-value project)
            ACCOUNT=jfr-lab@$PROJECT.iam.gserviceaccount.com
            kubectl create namespace jfr
            kubectl create serviceaccount jfr-job --namespace=jfr
            kubectl create rolebinding jfr-runner --namespace=jfr --clusterrole=edit --user=$ACCOUNT --user=$(gcloud iam service-accounts describe $ACCOUNT --format='value(uniqueId)')
            NUMBER=$(gcloud projects describe $PROJECT --format='value(projectNumber)')
            gcloud storage buckets add-iam-policy-binding gs://jfr-lab-$PROJECT --role=roles/storage.objectUser --member="principal://iam.googleapis.com/projects/$NUMBER/locations/global/workloadIdentityPools/$PROJECT.svc.id.goog/subject/ns/jfr/sa/jfr-job" > /dev/null

    .. tab-item:: EKS
        :sync: eks

        1. In CloudShell, show your quota of On-Demand vCPUs:

           .. code-block:: bash

               aws service-quotas get-service-quota --service-code ec2 --quota-code L-1216C47A --query Quota.Value --output text

           The jobs, the ``Runner``, and the cluster itself share it. The test needs at
           least 8. The 64 vCPU example of Part 2 needs about 70. To ask for more, change
           the last number and run:

           .. code-block:: bash

               aws service-quotas request-service-quota-increase --service-code ec2 --quota-code L-1216C47A --desired-value 72

        2. In CloudShell, install ``eksctl``:

           .. code-block:: bash

               mkdir -p ~/.local/bin ~/jfr_eks && cd ~/jfr_eks
               curl -sSLf https://github.com/eksctl-io/eksctl/releases/latest/download/eksctl_Linux_amd64.tar.gz | tar xz -C ~/.local/bin

        3. In the same folder, create the two files of the cluster. The first one
           describes the cluster and its permissions. The second one describes the
           machines, the namespace ``jfr``, and the shared disk.

           .. dropdown:: Cluster (click to show, then use the copy button)

               .. literalinclude:: /_static/eks_cluster.yaml
                  :language: yaml
                  :prepend: cat > eks_cluster.yaml <<'EOF'
                  :append: EOF

           .. dropdown:: Machines and disk (click to show, then use the copy button)

               .. literalinclude:: /_static/eks_nodes.yaml
                  :language: yaml
                  :prepend: cat > eks_nodes.yaml <<'EOF'
                  :append: EOF

           The ``NodePool`` in the second file lists the instance types that the jobs can
           use. Add the types that your jobs need. ``limits`` is the largest number of
           vCPUs that run at the same time.

        4. Create the cluster. This takes about 15 minutes. Press a key every 10
           minutes, since CloudShell closes after 20 minutes without input.

           .. code-block:: bash

               cd ~/jfr_eks
               cat > create_eks.sh <<'EOF'
               set -euo pipefail
               resource() { aws cloudformation describe-stack-resource --stack-name jfr-lab --logical-resource-id "$1" --query StackResourceDetail.PhysicalResourceId --output text; }
               cluster() { aws eks describe-cluster --name jfr-lab --query "cluster.$1" --output text; }
               # Replace the names with a $ in a file by their values.
               fill() { python3 -c "import os, string, sys; print(string.Template(sys.stdin.read()).substitute(os.environ))" < "$1"; }
               ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
               BUCKET=$(resource StagingBucket)
               RUNNER_ROLE=$(resource RunnerInstanceRole)
               EFS=$(resource RunFileSystem)
               SUBNET1=$(resource PublicSubnet1)
               SUBNET2=$(resource PublicSubnet2)
               BATCH_GROUP=$(resource BatchSecurityGroup)
               export AWS_REGION ACCOUNT BUCKET RUNNER_ROLE EFS SUBNET1 SUBNET2 BATCH_GROUP
               fill eks_cluster.yaml > cluster_filled.yaml
               ~/.local/bin/eksctl create cluster -f cluster_filled.yaml
               aws eks update-kubeconfig --name jfr-lab --alias jfr-eks
               NODE_ROLE=$(cluster computeConfig.nodeRoleArn)
               NODE_ROLE=${NODE_ROLE##*/}
               CLUSTER_GROUP=$(cluster resourcesVpcConfig.clusterSecurityGroupId)
               export NODE_ROLE CLUSTER_GROUP
               fill eks_nodes.yaml | kubectl apply -f -
               kubectl create serviceaccount jfr-job --namespace=jfr
               # The Runner needs this file. It has no password and no token.
               aws eks update-kubeconfig --name jfr-lab --alias jfr-eks --kubeconfig kubeconfig
               aws s3 cp kubeconfig s3://$BUCKET/setup/kubeconfig
               echo "The cluster is ready"
               EOF
               bash create_eks.sh

           The last line is ``The cluster is ready``. If the script stops with an error
           or CloudShell closes before, delete the cluster
           (:ref:`cloud_kubernetes_delete`) and run this block again.

Step 2. Connect the Runner to the cluster
-----------------------------------------

.. tab-set::
    :sync-group: cluster

    .. tab-item:: GKE
        :sync: gke

        On the VM, install the login plugin of GKE, get the address of the cluster, and
        install the ``kubernetes`` extra:

        .. code-block:: bash

            sudo apt-get update && sudo apt-get install -y google-cloud-cli-gke-gcloud-auth-plugin kubectl
            gcloud container clusters get-credentials jfr-lab --region=us-central1
            uv pip install "jobflow-remote[gcp,kubernetes] @ git+https://github.com/hrushikesh-s/jobflow-remote.git@cloud-worker-kubernetes" "qtoolkit[gcp,kubernetes] @ git+https://github.com/hrushikesh-s/qtoolkit.git@kubernetes"

    .. tab-item:: EKS
        :sync: eks

        On the instance, get the address of the cluster and install the ``kubernetes``
        extra:

        .. code-block:: bash

            BUCKET=$(aws cloudformation describe-stacks --stack-name jfr-lab --query "Stacks[0].Outputs[?OutputKey=='S3BucketName'].OutputValue" --output text)
            mkdir -p ~/.kube && aws s3 cp s3://$BUCKET/setup/kubeconfig ~/.kube/config && chmod 600 ~/.kube/config
            uv pip install "jobflow-remote[aws,kubernetes] @ git+https://github.com/hrushikesh-s/jobflow-remote.git@cloud-worker-kubernetes" "qtoolkit[aws,kubernetes] @ git+https://github.com/hrushikesh-s/qtoolkit.git@kubernetes"

Step 3. Add the worker to the project file
------------------------------------------

The script below adds one worker per container image to the project file. Run the last
three lines of the block again after every run of ``make_project.py``, which writes the
project file without these workers.

.. tab-set::
    :sync-group: cluster

    .. tab-item:: GKE
        :sync: gke

        On the VM:

        .. code-block:: bash

            cat > add_kubernetes.py <<'EOF'
            import subprocess
            from pathlib import Path

            import yaml

            # Worker name: container image
            IMAGES = {"gke_cpu": "docker.io/library/python:3.12"}
            REGION = "us-central1"
            SHARED = "/mnt/disks/jfr"
            PROJECT = subprocess.run(
                ["gcloud", "config", "get-value", "project"], capture_output=True, text=True, check=True
            ).stdout.strip()


            def job_template(image):
                container = {
                    "name": "job",
                    "image": image,
                    "resources": {
                        "requests": {"cpu": "1", "memory": "2Gi", "ephemeral-storage": "5Gi"},
                        "limits": {"memory": "2Gi", "ephemeral-storage": "5Gi"},
                    },
                    "volumeMounts": [{"name": "jfr", "mountPath": SHARED}],
                }
                return {
                    "spec": {
                        # Run a job again only if its pod is removed from its machine,
                        # for example because Google takes back the Spot VM.
                        "backoffLimit": 2,
                        "podFailurePolicy": {
                            "rules": [
                                {"action": "Count", "onPodConditions": [{"type": "DisruptionTarget"}]},
                                {"action": "FailJob", "onExitCodes": {"operator": "NotIn", "values": [0]}},
                            ]
                        },
                        "ttlSecondsAfterFinished": 86400,
                        "template": {
                            "spec": {
                                "restartPolicy": "Never",
                                "serviceAccountName": "jfr-job",
                                "activeDeadlineSeconds": 172800,
                                "containers": [container],
                                # The disk of the Runner VM
                                "volumes": [{"name": "jfr", "nfs": {"server": "10.42.0.2", "path": SHARED}}],
                            }
                        },
                    }
                }


            path = Path.home() / ".jfremote" / "gcp_ht.yaml"
            project = yaml.safe_load(path.read_text())
            for name, image in IMAGES.items():
                project["workers"][name] = {
                    "type": "cloud",
                    "scheduler_type": "kubernetes",
                    "scheduler_kwargs": {
                        "namespace": "jfr",
                        "context": f"gke_{PROJECT}_{REGION}_jfr-lab",
                        "job_template": job_template(image),
                    },
                    "storage_type": "gcs",
                    "storage_kwargs": {"bucket": f"jfr-lab-{PROJECT}", "prefix": "runs"},
                    "container_work_dir": f"{SHARED}/runs",
                }
            path.write_text(yaml.safe_dump(project, sort_keys=False))
            print(f"Added {', '.join(IMAGES)} to {path}")
            EOF
            python add_kubernetes.py
            jf -p gcp_ht project check --errors
            sudo systemctl restart jfr-runner

    .. tab-item:: EKS
        :sync: eks

        On the instance:

        .. code-block:: bash

            cat > add_kubernetes.py <<'EOF'
            from pathlib import Path

            import yaml

            # Worker name: container image
            IMAGES = {"eks_cpu": "docker.io/library/python:3.12"}
            SHARED = "/mnt/jfr"


            def job_template(image):
                container = {
                    "name": "job",
                    "image": image,
                    "resources": {"requests": {"cpu": "1", "memory": "2Gi"}, "limits": {"memory": "2Gi"}},
                    "volumeMounts": [{"name": "jfr", "mountPath": SHARED}],
                }
                return {
                    "spec": {
                        # Run a job again only if its pod is removed from its machine,
                        # for example because AWS takes back the Spot instance.
                        "backoffLimit": 2,
                        "podFailurePolicy": {
                            "rules": [
                                {"action": "Count", "onPodConditions": [{"type": "DisruptionTarget"}]},
                                {"action": "FailJob", "onExitCodes": {"operator": "NotIn", "values": [0]}},
                            ]
                        },
                        "ttlSecondsAfterFinished": 86400,
                        "template": {
                            "spec": {
                                "restartPolicy": "Never",
                                "serviceAccountName": "jfr-job",
                                "activeDeadlineSeconds": 172800,
                                # The machines of the NodePool in eks_nodes.yaml
                                "nodeSelector": {
                                    "karpenter.sh/nodepool": "jfr",
                                    "karpenter.sh/capacity-type": "on-demand",
                                },
                                "tolerations": [
                                    {"key": "jfr", "operator": "Equal", "value": "job", "effect": "NoSchedule"}
                                ],
                                "containers": [container],
                                # The EFS file system of the stack
                                "volumes": [{"name": "jfr", "persistentVolumeClaim": {"claimName": "jfr"}}],
                            }
                        },
                    }
                }


            path = Path.home() / ".jfremote" / "aws_ht.yaml"
            project = yaml.safe_load(path.read_text())
            for name, image in IMAGES.items():
                project["workers"][name] = {
                    "type": "cloud",
                    "scheduler_type": "kubernetes",
                    "scheduler_kwargs": {
                        "namespace": "jfr",
                        "context": "jfr-eks",
                        "job_template": job_template(image),
                    },
                    "storage_type": "s3",
                    "storage_kwargs": project["workers"]["aws_cpu"]["storage_kwargs"],
                    "container_work_dir": f"{SHARED}/runs",
                }
            path.write_text(yaml.safe_dump(project, sort_keys=False))
            print(f"Added {', '.join(IMAGES)} to {path}")
            EOF
            python add_kubernetes.py
            jf -p aws_ht project check --errors
            sudo systemctl restart jfr-runner

The check prints a ``✓`` for each worker, also for the new one.

``scheduler_kwargs`` are passed to ``qtoolkit.api.KubernetesIO``. The
``job_template`` has the format of the Kubernetes `Job
<https://kubernetes.io/docs/reference/kubernetes-api/batch/job-v1/>`_. Write amounts
of CPU, memory, and GPUs as strings.

To use your own image, build it first. On GKE, follow Part 2, Step 1 of
:ref:`cloud_gcp` up to ``gcloud builds submit``. On EKS, follow
:ref:`cloud_build_image`. Type its tag and a name for its worker into the boxes. Then
add the image to ``add_kubernetes.py`` and run the script again.

.. raw:: html

    <div class="jfr-inputs">
      <label>Image tag <input data-jfr="image_tag" value="my-image-v1" size="14"></label>
      <label>Worker <input data-jfr="worker" value="my_worker" size="14"></label>
    </div>

.. tab-set::
    :sync-group: cluster

    .. tab-item:: GKE
        :sync: gke

        On the VM:

        .. code-block:: bash

            sed -i "s|^\(IMAGES = {.*\)}$|\1, \"<worker>\": \"us-central1-docker.pkg.dev/$(gcloud config get-value project)/jfr-lab/jobs:<image_tag>\"}|" add_kubernetes.py
            python add_kubernetes.py
            jf -p gcp_ht project check --errors
            sudo systemctl restart jfr-runner

    .. tab-item:: EKS
        :sync: eks

        On the instance:

        .. code-block:: bash

            REPOSITORY=$(aws cloudformation describe-stacks --stack-name jfr-lab --query "Stacks[0].Outputs[?OutputKey=='EcrRepositoryUri'].OutputValue" --output text)
            sed -i "s|^\(IMAGES = {.*\)}$|\1, \"<worker>\": \"$REPOSITORY:<image_tag>\"}|" add_kubernetes.py
            python add_kubernetes.py
            jf -p aws_ht project check --errors
            sudo systemctl restart jfr-runner

Step 4. Run a test flow
-----------------------

The second job of this flow reads a file that the first job wrote to the shared
folder. ``pre_run`` installs jobflow-remote in the default Python image, so no image
is needed for this test.

.. tab-set::
    :sync-group: cluster

    .. tab-item:: GKE
        :sync: gke

        On the VM:

        .. code-block:: bash

            cat > test_kubernetes.py <<'EOF'
            from jobflow import Flow
            from qtoolkit.core.data_objects import QCloudResources

            from jobflow_remote import submit_flow
            from jobflow_remote.config.base import ExecutionConfig
            from jobflow_remote.utils.examples import read_file, write_file

            exec_config = ExecutionConfig(
                pre_run=(
                    'pip install -q --no-cache-dir "jobflow-remote[gcp] @ git+https://github.com/hrushikesh-s/jobflow-remote.git@cloud-worker-kubernetes" "qtoolkit[gcp] @ git+https://github.com/hrushikesh-s/qtoolkit.git@kubernetes"'
                )
            )
            first = write_file("shared folders work")
            second = read_file(first.output)
            submit_flow(
                Flow([first, second], name="kubernetes test"),
                worker="gke_cpu",
                project="gcp_ht",
                exec_config=exec_config,
                resources=QCloudResources(vcpus=1, memory=2048, time_limit=900),
            )
            EOF
            python test_kubernetes.py
            jf -p gcp_ht job list

    .. tab-item:: EKS
        :sync: eks

        On the instance:

        .. code-block:: bash

            cat > test_kubernetes.py <<'EOF'
            from jobflow import Flow
            from qtoolkit.core.data_objects import QCloudResources

            from jobflow_remote import submit_flow
            from jobflow_remote.config.base import ExecutionConfig
            from jobflow_remote.utils.examples import read_file, write_file

            exec_config = ExecutionConfig(
                pre_run=(
                    'pip install -q --no-cache-dir "jobflow-remote[aws] @ git+https://github.com/hrushikesh-s/jobflow-remote.git@cloud-worker-kubernetes" "qtoolkit[aws] @ git+https://github.com/hrushikesh-s/qtoolkit.git@kubernetes"'
                )
            )
            first = write_file("shared folders work")
            second = read_file(first.output)
            submit_flow(
                Flow([first, second], name="kubernetes test"),
                worker="eks_cpu",
                project="aws_ht",
                exec_config=exec_config,
                resources=QCloudResources(vcpus=1, memory=2048, time_limit=900),
            )
            EOF
            python test_kubernetes.py
            jf -p aws_ht job list

Run the last command again until both jobs are ``COMPLETED``. The first job waits
some minutes for a machine. Then print the output of the second job. Type its DB id
into the box.

.. raw:: html

    <div class="jfr-inputs">
      <label>DB id <input data-jfr="db_id" size="8"></label>
    </div>

.. tab-set::
    :sync-group: cluster

    .. tab-item:: GKE
        :sync: gke

        .. code-block:: bash

            jf -p gcp_ht job output <db_id>

    .. tab-item:: EKS
        :sync: eks

        .. code-block:: bash

            jf -p aws_ht job output <db_id>

It prints ``'shared folders work'``.

Part 2: Choosing the resources of each job
==========================================

``QCloudResources`` has the same fields as on AWS (see :ref:`cloud_resources`),
except ``queue_name``. Kubernetes starts a pod on a machine that has the requested
``vcpus`` and ``memory`` free. The jobs run on On-Demand machines, while the other two
guides use Spot by default. To choose the machine type or a Spot machine for a job,
set them in ``scheduler_kwargs``. They are merged into the ``job_template`` of the
worker.

.. tab-set::
    :sync-group: cluster

    .. tab-item:: GKE
        :sync: gke

        This job runs alone on an On-Demand C4D machine with 64 vCPUs:

        .. code-block:: python

            QCloudResources(
                vcpus=60,
                memory=100000,
                time_limit=6 * 3600,
                scheduler_kwargs={
                    "spec": {
                        "template": {
                            "metadata": {
                                "annotations": {
                                    "cluster-autoscaler.kubernetes.io/safe-to-evict": "false"
                                }
                            },
                            "spec": {
                                "nodeSelector": {
                                    "cloud.google.com/compute-class": "Performance",
                                    "cloud.google.com/machine-family": "c4d",
                                }
                            },
                        }
                    }
                },
            )

        * With the compute class ``Performance``, each job has its own machine. GKE
          chooses its size from ``vcpus`` and ``memory``.
        * For a Spot machine, add ``"cloud.google.com/gke-spot": "true"`` to the
          ``nodeSelector`` and leave out the ``annotations``.
        * For a GPU, set ``gpus`` and the GPU type instead of the two lines above, for
          example ``"cloud.google.com/gke-accelerator": "nvidia-tesla-a100"``. GKE
          accepts at most 11 vCPUs and 74 GiB of memory for a job with one A100. Add the
          libraries of the GPU driver in the ``pre_run`` of the job:

          .. code-block:: python

              ExecutionConfig(
                  pre_run="export LD_LIBRARY_PATH=/usr/local/nvidia/lib64:$LD_LIBRARY_PATH"
              )

    .. tab-item:: EKS
        :sync: eks

        This job runs on an On-Demand instance with 64 vCPUs:

        .. code-block:: python

            QCloudResources(
                vcpus=60,
                memory=110000,
                time_limit=6 * 3600,
                scheduler_kwargs={
                    "spec": {
                        "template": {
                            "metadata": {"annotations": {"karpenter.sh/do-not-disrupt": "true"}},
                            "spec": {
                                "nodeSelector": {"node.kubernetes.io/instance-type": "c7a.16xlarge"}
                            },
                        }
                    }
                },
            )

        * The instance type must be in the ``NodePool`` of the cluster. To add a type
          later, change the name below and run this in CloudShell:

          .. code-block:: bash

              kubectl patch nodepool jfr --type=json -p '[{"op": "add", "path": "/spec/template/spec/requirements/1/values/-", "value": "c7a.8xlarge"}]'

        * For a Spot instance, add ``"karpenter.sh/capacity-type": "spot"`` to the
          ``nodeSelector`` and leave out the ``annotations``.
        * This guide does not cover GPUs on EKS. The ``NodePool`` has no GPU instance type,
          so a job with ``gpus`` waits until you stop it.

* A machine with 64 vCPUs has fewer than 64 free, since Kubernetes itself needs some.
  Request about 4 less. ``vcpus`` is no limit, so MPI can still use all 64.
* A job without ``time_limit`` stops after 48 hours, the ``activeDeadlineSeconds`` of
  the ``job_template``. The time includes the download of the image, but not the time
  until a machine is ready.
* Google and AWS can take back a Spot machine at any time. The cluster can also replace
  an On-Demand machine, for example for an update. The job then starts again from the
  beginning, at most 2 times. ``max_retries`` changes this number. Jobs that fail in the
  container or reach their time limit do not start again.
* For long jobs, use On-Demand machines and the ``annotations`` of the example. They keep
  Kubernetes from moving a running job to another machine, for 7 days on GKE. On EKS, an
  update of the machine waits at most 48 hours for the job. Do not use them for Spot
  machines. The job may then not start again after its machine is taken back.
* Kubernetes has no option for the stack limit. If your code needs a large stack, add
  ``ulimit -s unlimited`` to the ``pre_run`` of the job.
* A job runs on one machine. Jobs with MPI over several machines are not supported.

Checking and managing jobs
==========================

The ``jf`` commands are the same as on AWS (see :ref:`cloud_manage`). On GKE, use
``-p gcp_ht``. Type the DB id of a job into the box. On the VM or the instance, print its
information:

.. raw:: html

    <div class="jfr-inputs">
      <label>DB id <input data-jfr="db_id" size="8"></label>
    </div>

.. tab-set::
    :sync-group: cluster

    .. tab-item:: GKE
        :sync: gke

        .. code-block:: bash

            jf -p gcp_ht job info <db_id>

    .. tab-item:: EKS
        :sync: eks

        .. code-block:: bash

            jf -p aws_ht job info <db_id>

A job shows ``SUBMITTED`` until its container starts. If the code of the job failed,
``error`` has the message. If Kubernetes stopped the job, ``queue_state_reason`` often
has only the exit code, for example 137 at the time limit or if the memory was not
enough. To see the exact reason, or why a job waits, use ``kubectl`` in Cloud Shell
(GKE) or CloudShell (EKS):

.. code-block:: bash

    kubectl get pods --namespace=jfr -o wide
    kubectl get events --namespace=jfr --sort-by=.lastTimestamp | tail -20

``process_id`` in the information of a job is the name of its Kubernetes ``Job``. Type
this name into the box, and run the commands in Cloud Shell or CloudShell:

.. raw:: html

    <div class="jfr-inputs">
      <label>Kubernetes Job <input data-jfr="k8s_job" size="38"></label>
    </div>

.. code-block:: bash

    kubectl describe pods --namespace=jfr --selector=job-name=<k8s_job>
    kubectl logs --namespace=jfr job/<k8s_job>

* ``Pending`` with an event ``TriggeredScaleUp`` or ``Nominated`` means that the cluster
  tries to start a machine. If there is no such event, or the job is still ``Pending``
  after 10 minutes, check the quotas, the machine type, and the requested resources. The
  machine type may also have no free capacity.
* A wrong image name or a missing shared folder shows as ``ImagePullBackOff`` or
  ``FailedMount``. The job then waits until its time limit, 48 hours by default, and
  costs money during this time. Stop it with ``jf job stop`` and its DB id, as in
  :ref:`cloud_manage`.
* If the error of a job in ``REMOTE_ERROR`` contains ``JOB_ID_UNKNOWN``, Kubernetes may
  have received the job and run it. Delete it before you retry, rerun, or delete the job
  with ``jf``. Type the ``job_id`` from the error into the box above, and run:

  .. code-block:: bash

      kubectl delete job <k8s_job> --namespace=jfr --ignore-not-found

* Kubernetes deletes a finished ``Job`` after one day, and its log earlier if the
  machine is deleted. The files of the job stay in the shared folder and in the
  bucket.

.. _cloud_kubernetes_delete:

Deleting the cluster
====================

Wait until no job runs. The bucket, the shared folders, and the results in MongoDB
stay. Delete the cluster before the setup of :ref:`cloud_gcp` or the stack of
:ref:`cloud_cleanup`, since it uses their network.

.. tab-set::
    :sync-group: cluster

    .. tab-item:: GKE
        :sync: gke

        1. On the VM, remove the workers of the cluster from the project. Otherwise the VM
           does not stop itself any more after the cluster is deleted:

           .. code-block:: bash

               python make_project.py && sudo systemctl restart jfr-runner

        2. In Cloud Shell, delete the cluster and the permissions of Step 1:

           .. code-block:: bash

               PROJECT=$(gcloud config get-value project) REGION=us-central1
               gcloud container clusters delete jfr-lab --region=$REGION --quiet
               for role in container.defaultNodeServiceAccount container.clusterViewer; do
                 gcloud projects remove-iam-policy-binding $PROJECT --member=serviceAccount:jfr-lab@$PROJECT.iam.gserviceaccount.com --role=roles/$role --condition=None > /dev/null
               done
               NUMBER=$(gcloud projects describe $PROJECT --format='value(projectNumber)')
               gcloud storage buckets remove-iam-policy-binding gs://jfr-lab-$PROJECT --role=roles/storage.objectUser --member="principal://iam.googleapis.com/projects/$NUMBER/locations/global/workloadIdentityPools/$PROJECT.svc.id.goog/subject/ns/jfr/sa/jfr-job" > /dev/null
               gcloud container clusters list

    .. tab-item:: EKS
        :sync: eks

        1. On the instance, remove the workers of the cluster from the project:

           .. code-block:: bash

               MONGO_HOST=127.0.0.1 MONGO_PORT=27017 python make_project.py && sudo systemctl restart jfr-runner

        2. In CloudShell, delete the machines and the cluster. This takes about 15
           minutes. Press a key every 10 minutes.

           .. code-block:: bash

               aws eks update-kubeconfig --name jfr-lab --alias jfr-eks
               kubectl delete jobs --all --namespace=jfr
               kubectl delete nodepool jfr
               kubectl delete nodeclass jfr
               ~/.local/bin/eksctl delete cluster --name jfr-lab --region $AWS_REGION --wait
               aws cloudformation delete-stack --stack-name eksctl-jfr-lab-cluster
               aws cloudformation wait stack-delete-complete --stack-name eksctl-jfr-lab-cluster
               aws eks list-clusters

           If the cluster was not created completely, the ``kubectl`` and ``eksctl``
           commands print errors. You can ignore them. The two ``cloudformation`` commands
           delete what is left of it.

The last command prints no cluster.

.. _cloud_kubernetes_other:

Other clusters
==============

On another cluster, for example of your university, the worker needs:

* A kubeconfig file with access to the cluster on the machine of the ``Runner``. Its
  user must be able to create, list, and delete ``Jobs`` in one namespace.
* A bucket. ``S3Storage`` also works with other storage systems that have the S3 API.
  Set their address as ``endpoint_url`` in ``storage_kwargs``.
* A volume that many pods can use at the same time (``ReadWriteMany``), mounted at the
  parent folder of ``container_work_dir``. Without it, a job cannot read the folder of
  an earlier job.
* Access to the bucket for the ``Runner`` and for the jobs. The jobs can get the keys
  from a Kubernetes ``Secret`` in the ``env`` of the container.

Copy the ``job_template`` of Step 3 and replace the ``nodeSelector``, ``tolerations``,
``serviceAccountName``, and ``volumes`` with those of your cluster.

.. raw:: html
   :file: ../_static/jfr_inputs.html
