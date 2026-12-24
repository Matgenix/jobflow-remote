.. _cloud_gcp:

======================
Running on Cloud (GCP)
======================

A ``cloud`` worker can also run jobs on Google Cloud Batch. It works as on AWS
(see :ref:`cloud`). This page describes the setup on Google Cloud and the steps
that differ from AWS.

.. list-table::
   :header-rows: 1
   :widths: 24 38 38

   * -
     - AWS
     - Google Cloud
   * - Scheduler
     - AWS Batch, with job queues and job definitions
     - Google Cloud Batch. It has no queues. The ``job_template`` of the worker
       describes the jobs.
   * - Copy of the job folders
     - S3 bucket
     - Cloud Storage bucket
   * - Shared job folders
     - EFS file system
     - A disk of the ``Runner`` VM, shared with NFS
   * - Container images
     - ECR and CodeBuild
     - Artifact Registry and Cloud Build
   * - Machines
     - Several jobs can share one instance
     - Each job gets its own VM, which is deleted when the job ends
   * - Place of the ``Runner``
     - Your computer or an EC2 instance
     - A Compute Engine VM

The ``Runner`` VM also holds the MongoDB database and the disk with the job
folders. Every job mounts this disk at ``/mnt/disks/jfr``, so a job can read the
folder of an earlier job. The VM must run while jobs run.

The commands of this page run in two terminals:

* **Cloud Shell** is a terminal in the Google Cloud Console in your web browser.
  Open https://console.cloud.google.com/, choose your project, and click
  **Activate Cloud Shell** at the top right. Your user needs the ``Owner`` role
  of the project. The prompt contains ``cloudshell``.
* **On the VM** means a shell on the ``Runner`` VM (Step 3). The prompt contains
  ``jfr-runner``.

Part 1: One-time setup
======================

Step 1. Check the project and its quotas
----------------------------------------

The project needs a billing account. Create a budget under **Billing**,
**Budgets & alerts**, so that Google emails you when the cost passes an amount
you choose.

In Cloud Shell, turn on the services and show the quotas of the region:

.. code-block:: bash

    PROJECT=$(gcloud config get-value project)
    gcloud services enable batch.googleapis.com compute.googleapis.com storage.googleapis.com artifactregistry.googleapis.com cloudbuild.googleapis.com logging.googleapis.com iap.googleapis.com
    gcloud compute regions describe us-central1 --format=json | jq -r '.quotas[] | select(.metric | test("CPUS|GPUS")) | [.metric, .limit] | @tsv'

Not every machine type has its own line here. The Google Cloud Console shows all
quotas under **IAM & Admin**, **Quotas & System Limits**. You can ask for higher
quotas on the same page.

Step 2. Create the bucket, the image repository, and the service accounts
--------------------------------------------------------------------------

In Cloud Shell:

.. code-block:: bash

    PROJECT=$(gcloud config get-value project) REGION=us-central1
    JOBS=jfr-lab@$PROJECT.iam.gserviceaccount.com BUILD=jfr-lab-build@$PROJECT.iam.gserviceaccount.com
    gcloud storage buckets create gs://jfr-lab-$PROJECT --location=$REGION --uniform-bucket-level-access --public-access-prevention
    gcloud artifacts repositories create jfr-lab --repository-format=docker --location=$REGION
    gcloud iam service-accounts create jfr-lab
    gcloud iam service-accounts create jfr-lab-build
    sleep 10
    for role in batch.jobsEditor batch.agentReporter logging.logWriter artifactregistry.reader; do
      gcloud projects add-iam-policy-binding $PROJECT --member=serviceAccount:$JOBS --role=roles/$role --condition=None > /dev/null
    done
    for role in logging.logWriter artifactregistry.writer; do
      gcloud projects add-iam-policy-binding $PROJECT --member=serviceAccount:$BUILD --role=roles/$role --condition=None > /dev/null
    done
    gcloud iam service-accounts add-iam-policy-binding $JOBS --member=serviceAccount:$JOBS --role=roles/iam.serviceAccountUser > /dev/null
    gcloud storage buckets add-iam-policy-binding gs://jfr-lab-$PROJECT --member=serviceAccount:$JOBS --role=roles/storage.objectUser > /dev/null
    gcloud storage buckets add-iam-policy-binding gs://jfr-lab-$PROJECT --member=serviceAccount:$BUILD --role=roles/storage.objectViewer > /dev/null

The ``Runner`` and the jobs use the service account ``jfr-lab``, so no keys are
stored in files. Cloud Build uses ``jfr-lab-build``.

Step 3. Create the Runner VM
----------------------------

The VM is an ``e2-small`` with a disk of 30 GB for the job folders. It costs
about 0.022 USD per hour while it runs, including its public IP address, plus
about 5 USD per month for its two disks. Step 5 makes it stop itself when it has
no work.

1. In Cloud Shell, create the script that runs at each start of the VM. It mounts
   the disk and installs MongoDB and the NFS server at the first start.

   .. dropdown:: Script (click to show, then use the copy button)

       .. literalinclude:: /_static/gcp_startup.sh
          :language: bash
          :prepend: cat > startup.sh <<'EOF'
          :append: EOF

2. In Cloud Shell, create the network, the disk, and the VM. The firewall lets
   only Google's Identity-Aware Proxy open SSH connections, and only the VMs of
   the network use NFS.

   .. code-block:: bash

       PROJECT=$(gcloud config get-value project) REGION=us-central1 ZONE=us-central1-a
       gcloud compute networks create jfr-lab --subnet-mode=custom
       gcloud compute networks subnets create jfr-lab --network=jfr-lab --region=$REGION --range=10.42.0.0/20 --enable-private-ip-google-access
       gcloud compute firewall-rules create jfr-lab-ssh --network=jfr-lab --allow=tcp:22 --source-ranges=35.235.240.0/20 --target-tags=jfr-runner
       gcloud compute firewall-rules create jfr-lab-nfs --network=jfr-lab --allow=tcp:2049 --source-ranges=10.42.0.0/20 --target-tags=jfr-runner
       gcloud compute disks create jfr-runs --zone=$ZONE --type=pd-balanced --size=30GB
       gcloud compute instances create jfr-runner --zone=$ZONE --machine-type=e2-small \
         --image-family=debian-12 --image-project=debian-cloud --boot-disk-size=20GB --boot-disk-type=pd-balanced \
         --disk=name=jfr-runs,device-name=jfr-runs,auto-delete=no \
         --subnet=jfr-lab --private-network-ip=10.42.0.2 --tags=jfr-runner \
         --service-account=jfr-lab@$PROJECT.iam.gserviceaccount.com --scopes=cloud-platform \
         --metadata-from-file=startup-script=startup.sh

3. In Cloud Shell, open a shell on the VM. Use the same command every time.

   .. code-block:: bash

       gcloud compute ssh jfr-runner --zone=us-central1-a --tunnel-through-iap

4. On the VM, wait until the startup script is done. Then add 2 GB of swap, since
   the VM has only 2 GB of memory.

   .. code-block:: bash

       until systemctl is-active -q mongod && systemctl is-active -q nfs-server; do echo "waiting"; sleep 10; done
       sudo dd if=/dev/zero of=/swapfile bs=1M count=2048 status=none && sudo chmod 600 /swapfile && sudo mkswap /swapfile && sudo swapon /swapfile && echo '/swapfile swap swap defaults 0 0' | sudo tee -a /etc/fstab > /dev/null

Step 4. Install jobflow-remote and create the project file
----------------------------------------------------------

1. On the VM, install jobflow-remote with the ``gcp`` extra:

   .. code-block:: bash

       curl -LsSf https://astral.sh/uv/install.sh | sh
       export PATH="$HOME/.local/bin:$PATH"
       uv venv ~/.venvs/jfr --python 3.12
       echo 'source ~/.venvs/jfr/bin/activate' >> ~/.bashrc && source ~/.venvs/jfr/bin/activate
       uv pip install "jobflow-remote[gcp] @ git+https://github.com/hrushikesh-s/jobflow-remote.git@gcp-batch" "qtoolkit[gcp] @ git+https://github.com/hrushikesh-s/qtoolkit.git@gcp-batch"

2. On the VM, create the script ``make_project.py``. It writes
   ``~/.jfremote/gcp_ht.yaml`` with one worker per container image.

   .. code-block:: bash

       cat > make_project.py <<'EOF'
       import subprocess
       from pathlib import Path

       import yaml

       # Worker name: container image
       IMAGES = {"gcp_cpu": "docker.io/library/python:3.12"}
       REGION = "us-central1"
       SHARED = "/mnt/disks/jfr"
       PROJECT = subprocess.run(
           ["gcloud", "config", "get-value", "project"], capture_output=True, text=True, check=True
       ).stdout.strip()


       def store(store_type, database, collection):
           return {
               "type": store_type,
               "host": "127.0.0.1",
               "port": 27017,
               "database": database,
               "collection_name": collection,
           }


       def job_template(image):
           return {
               "taskGroups": [
                   {
                       "taskSpec": {
                           "runnables": [{"container": {"imageUri": image}}],
                           "computeResource": {"cpuMilli": 1000, "memoryMib": 1800},
                           "maxRunDuration": "7200s",
                           # Run a job again only if Google takes back its Spot VM (exit code 50001).
                           "maxRetryCount": 2,
                           "lifecyclePolicies": [
                               {"action": "RETRY_TASK", "actionCondition": {"exitCodes": [50001]}}
                           ],
                           # The disk of the Runner VM
                           "volumes": [
                               {"nfs": {"server": "10.42.0.2", "remotePath": SHARED}, "mountPath": SHARED}
                           ],
                       }
                   }
               ],
               "allocationPolicy": {
                   "location": {"allowedLocations": [f"regions/{REGION}"]},
                   "instances": [{"policy": {"provisioningModel": "SPOT"}}],
                   "serviceAccount": {"email": f"jfr-lab@{PROJECT}.iam.gserviceaccount.com"},
                   "network": {
                       "networkInterfaces": [
                           {
                               "network": f"projects/{PROJECT}/global/networks/jfr-lab",
                               "subnetwork": f"projects/{PROJECT}/regions/{REGION}/subnetworks/jfr-lab",
                           }
                       ]
                   },
               },
               "logsPolicy": {"destination": "CLOUD_LOGGING"},
           }


       project = {
           "name": "gcp_ht",
           "runner": {"delay_checkout": 10, "delay_check_run_status": 10, "delay_advance_status": 10},
           "queue": {"store": store("MongoStore", "jfr_gcp_queue", "jobs")},
           "jobstore": {
               "docs_store": store("MongoStore", "jfr_gcp_outputs", "outputs"),
               "additional_stores": {"data": store("GridFSStore", "jfr_gcp_outputs", "data")},
           },
           "workers": {
               name: {
                   "type": "cloud",
                   "scheduler_type": "gcp_batch",
                   "scheduler_kwargs": {
                       "project_id": PROJECT,
                       "region": REGION,
                       "job_template": job_template(image),
                   },
                   "storage_type": "gcs",
                   "storage_kwargs": {"bucket": f"jfr-lab-{PROJECT}", "prefix": "runs"},
                   "container_work_dir": f"{SHARED}/runs",
               }
               for name, image in IMAGES.items()
           },
       }

       path = Path.home() / ".jfremote" / "gcp_ht.yaml"
       path.parent.mkdir(exist_ok=True)
       path.touch(mode=0o600)
       path.write_text(yaml.safe_dump(project, sort_keys=False))
       print(f"Created {path}")
       EOF

3. On the VM, create the project file, check the connections, and create the
   queue database:

   .. code-block:: bash

       python make_project.py
       jf -p gcp_ht project check --errors
       jf -p gcp_ht admin reset

``scheduler_kwargs`` are passed to ``qtoolkit.api.GCPBatchIO``, and
``storage_kwargs`` to ``jobflow_remote.remote.storage.GCSStorage``. The
``job_template`` has the format of the `Job resource
<https://cloud.google.com/batch/docs/reference/rest/v1/projects.locations.jobs>`_
of Google Cloud Batch. The template above runs the jobs on Spot VMs.

Step 5. Start the Runner as a service
-------------------------------------

1. On the VM, create the service. It starts the ``Runner`` again after a crash or
   a restart of the VM.

   .. code-block:: bash

       sudo tee /etc/systemd/system/jfr-runner.service > /dev/null <<EOF
       [Unit]
       Description=jobflow-remote Runner of the project gcp_ht
       After=network-online.target mongod.service
       Wants=network-online.target

       [Service]
       User=$USER
       ExecStart=$HOME/.venvs/jfr/bin/jf -p gcp_ht runner run
       Restart=always
       RestartSec=60

       [Install]
       WantedBy=multi-user.target
       EOF
       sudo systemctl daemon-reload && sudo systemctl enable --now jfr-runner && systemctl is-active jfr-runner

   The last command prints ``active``.

2. On the VM, make the VM stop itself when it has no work. A timer runs the
   script every 10 minutes, the first time 30 minutes after the start of the VM.
   The script stops the VM when no job is ready, queued, or running, no Google
   Cloud Batch job is active, no job changed in the last 30 minutes, and no shell
   is open.

   .. code-block:: bash

       cat > ~/jfr_idle_stop.py <<'EOF'
       import subprocess
       from datetime import datetime, timedelta, timezone

       from jobflow_remote import JobController
       from jobflow_remote.jobs.state import JobState

       idle_states = {
           JobState.WAITING, JobState.COMPLETED, JobState.FAILED, JobState.PAUSED,
           JobState.STOPPED, JobState.USER_STOPPED, JobState.REMOTE_ERROR,
       }
       jc = JobController.from_project_name("gcp_ht")
       active = jc.count_jobs(states=[s for s in JobState if s not in idle_states])
       # The jobs use the disk of this VM, so it must not stop while one of them runs.
       scheduler = next(iter(jc.project.workers.values())).get_scheduler_io()
       cloud = len(scheduler.get_jobs_list())
       last = jc.get_jobs_info(sort=[("updated_on", -1)], limit=1)
       now = datetime.now(timezone.utc)
       recent = bool(last) and now - last[0].updated_on.replace(tzinfo=timezone.utc) < timedelta(minutes=30)
       shell = bool(subprocess.run(["who"], capture_output=True).stdout.strip())
       print(f"active jobs: {active}, Google jobs: {cloud}, job changed in the last 30 min: {recent}, shell open: {shell}")
       if not (active or cloud or recent or shell):
           subprocess.run(["sudo", "systemctl", "poweroff"], check=True)
       EOF
       sudo tee /etc/systemd/system/jfr-idle-stop.service > /dev/null <<EOF
       [Unit]
       Description=Stop the VM when the jobflow-remote Runner has no work
       After=mongod.service

       [Service]
       Type=oneshot
       User=$USER
       ExecStart=$HOME/.venvs/jfr/bin/python $HOME/jfr_idle_stop.py
       EOF
       sudo tee /etc/systemd/system/jfr-idle-stop.timer > /dev/null <<EOF
       [Timer]
       OnBootSec=30min
       OnUnitActiveSec=10min

       [Install]
       WantedBy=timers.target
       EOF
       sudo systemctl daemon-reload && sudo systemctl enable --now jfr-idle-stop.timer && python ~/jfr_idle_stop.py

To use a stopped VM, start it in Cloud Shell. MongoDB and the ``Runner`` start
with it.

.. code-block:: bash

    gcloud compute instances start jfr-runner --zone=us-central1-a

Step 6. Run a test flow
-----------------------

On the VM, submit a flow of two small jobs. Its ``pre_run`` installs
jobflow-remote in the default Python image when a job starts, so no image is
needed for this test.

.. code-block:: bash

    cat > test_gcp.py <<'EOF'
    from jobflow import Flow
    from qtoolkit.core.data_objects import QCloudResources

    from jobflow_remote import submit_flow
    from jobflow_remote.config.base import ExecutionConfig
    from jobflow_remote.utils.examples import add

    exec_config = ExecutionConfig(
        pre_run=(
            'pip install -q --no-cache-dir "jobflow-remote[gcp] @ git+https://github.com/hrushikesh-s/jobflow-remote.git@gcp-batch" "qtoolkit[gcp] @ git+https://github.com/hrushikesh-s/qtoolkit.git@gcp-batch"'
        )
    )
    first = add(1, 2)
    second = add(first.output, 3)
    submit_flow(
        Flow([first, second]),
        worker="gcp_cpu",
        project="gcp_ht",
        exec_config=exec_config,
        resources=QCloudResources(vcpus=2, memory=4000, time_limit=900),
    )
    EOF
    python test_gcp.py
    jf -p gcp_ht job list

Run the last command again until both jobs are ``COMPLETED``. Then
``jf -p gcp_ht job output 2`` prints ``6``.

Part 2: Running a campaign
==========================

Step 1. Build a container image
-------------------------------

In Cloud Shell, make a new folder for the image. Cloud Build uploads all files of
this folder.

.. code-block:: bash

    mkdir -p ~/jfr_image && cd ~/jfr_image

Create the ``Dockerfile`` there, as in item 1 of :ref:`cloud_build_image` of the
AWS guide. Then replace the two packages for AWS with those for Google Cloud:

.. code-block:: bash

    sed -i -e 's|jobflow-remote\[aws\] @ [^"]*|jobflow-remote[gcp] @ git+https://github.com/hrushikesh-s/jobflow-remote.git@gcp-batch|' -e 's|qtoolkit\[aws\] @ [^"]*|qtoolkit[gcp] @ git+https://github.com/hrushikesh-s/qtoolkit.git@gcp-batch|' Dockerfile

The PyTorch of this ``Dockerfile`` runs on CPUs. For a GPU image, change it first:

.. code-block:: bash

    sed -i 's|whl/cpu|whl/cu124|' Dockerfile

Build the image in the same folder. Give every build a new tag. Type the tag and a
name for the worker of this image into the boxes.

.. raw:: html

    <div class="jfr-inputs">
      <label>Image tag <input data-jfr="image_tag" value="my-image-v1" size="14"></label>
      <label>Worker <input data-jfr="worker" value="gcp_mace" size="14"></label>
    </div>

.. code-block:: bash

    PROJECT=$(gcloud config get-value project) REGION=us-central1 IMAGE_TAG="<image_tag>"
    IMAGE=$REGION-docker.pkg.dev/$PROJECT/jfr-lab/jobs:$IMAGE_TAG
    cat > cloudbuild.yaml <<EOF
    steps:
      - name: gcr.io/cloud-builders/docker
        args: [build, -t, $IMAGE, .]
    images: [$IMAGE]
    timeout: 7200s
    serviceAccount: projects/$PROJECT/serviceAccounts/jfr-lab-build@$PROJECT.iam.gserviceaccount.com
    options: {machineType: E2_HIGHCPU_32, diskSizeGb: 100, logging: CLOUD_LOGGING_ONLY}
    EOF
    gcloud builds submit . --config=cloudbuild.yaml --gcs-source-staging-dir=gs://jfr-lab-$PROJECT/build && echo $IMAGE

Then, on the VM, add a worker with the image to ``make_project.py``, create the
project file again, and restart the ``Runner``:

.. code-block:: bash

    sed -i "s|^\(IMAGES = {.*\)}$|\1, \"<worker>\": \"us-central1-docker.pkg.dev/$(gcloud config get-value project)/jfr-lab/jobs:<image_tag>\"}|" make_project.py
    python make_project.py && jf -p gcp_ht project check --errors && sudo systemctl restart jfr-runner

Step 2. Choose the resources of each job
----------------------------------------

``QCloudResources`` has the same fields as on AWS (see :ref:`cloud_resources`).
Google Cloud Batch chooses a machine type that has the requested ``vcpus`` and
``memory``. To choose the machine type or an On-Demand VM for a job, set them in
``scheduler_kwargs``. They are merged into the ``job_template`` of the worker:

.. code-block:: python

    QCloudResources(
        vcpus=64,
        memory=100000,
        time_limit=6 * 3600,
        scheduler_kwargs={
            "allocationPolicy": {
                "instances": [
                    {
                        "policy": {
                            "machineType": "c4d-highcpu-64",
                            "provisioningModel": "STANDARD",
                            "bootDisk": {"type": "hyperdisk-balanced", "sizeGb": 50},
                        }
                    }
                ]
            }
        },
    )

* A job without ``time_limit`` stops after 2 hours, the ``maxRunDuration`` of the
  ``job_template``.
* ``STANDARD`` is an On-Demand VM, and ``SPOT`` is a cheaper VM that Google can
  take back at any time. The job then starts again from the beginning, at most 2
  times, so use ``STANDARD`` for long jobs. ``max_retries`` changes this number.
  Jobs that fail for another reason do not start again.
* ``C4D`` machines need a ``hyperdisk-balanced`` boot disk.
* A vCPU is one hyperthread on most machine types, so ``c4d-highcpu-64`` has 32
  physical cores.
* Do not set ``gpus``, since ``GCPBatchIO`` does not accept it. A GPU comes with
  its machine type, for example ``a2-highgpu-1g`` with a ``pd-ssd`` boot disk.
  Also set ``"installGpuDrivers": True`` next to ``policy``, and add the
  libraries of the GPU driver in the ``pre_run`` of the job:

  .. code-block:: python

      ExecutionConfig(
          pre_run="export LD_LIBRARY_PATH=/usr/local/nvidia/lib64:$LD_LIBRARY_PATH"
      )

* With Open MPI 4.1, jobs with 32 or more MPI ranks can hang or crash when they
  start. Set ``OMPI_MCA_odls_base_num_threads=0`` in the ``environment`` of the
  job or in the image.

Use ``set_run_config`` to give jobs with a given name their own resources, as in
:ref:`cloud_submit`, with your workers and ``project="gcp_ht"``. Submit the flows
on the VM. First install the packages that create them, for example:

.. code-block:: bash

    uv pip install "atomate2[pheasy,ase]"

Checking and managing jobs
==========================

The ``jf`` commands are the same as on AWS (see :ref:`cloud_manage`). Run them on
the VM with ``-p gcp_ht``. Type the DB id of a job from ``jf -p gcp_ht job list``
into the box. The commands of this section update as you type.

.. raw:: html

    <div class="jfr-inputs">
      <label>DB id <input data-jfr="db_id" size="8"></label>
    </div>

* **Files of a job.** The disk is mounted on the VM too, so the files of a running
  job are in ``/mnt/disks/jfr/runs``. ``run_dir`` is the path of the job in this
  folder:

  .. code-block:: bash

      jf -p gcp_ht job info <db_id>

* **Logs and the reason of a failure.** The same command prints ``process_id``,
  the Google Cloud Batch job id. Type this id here:

  .. raw:: html

      <div class="jfr-inputs">
        <label>Google Cloud Batch job id <input data-jfr="batch_job_id" size="38"></label>
      </div>

  Then, in Cloud Shell, show the events and the log of the job:

  .. code-block:: bash

      JOB="<batch_job_id>"
      gcloud batch jobs describe $JOB --location=us-central1 --format="yaml(status)"
      gcloud logging read "labels.job_uid=$(gcloud batch jobs describe $JOB --location=us-central1 --format='value(uid)')" --order=asc --format="value(textPayload)" --limit=1000

* **Disk space.** The job folders stay on the disk and in the bucket. Check the
  disk with ``df -h /mnt/disks/jfr``. When no jobs run, make the disk larger in
  Cloud Shell, then extend the file system on the VM:

  .. code-block:: bash

      gcloud compute disks resize jfr-runs --zone=us-central1-a --size=100GB

  .. code-block:: bash

      sudo resize2fs /dev/disk/by-id/google-jfr-runs

.. raw:: html
   :file: ../_static/jfr_inputs.html

Deleting the setup
==================

Run this in Cloud Shell when no jobs run. It deletes the VM, its MongoDB database,
and the disk with the job folders. The bucket, the images, and the service accounts
stay.

.. code-block:: bash

    gcloud compute instances delete jfr-runner --zone=us-central1-a --quiet
    gcloud compute disks delete jfr-runs --zone=us-central1-a --quiet
    gcloud compute firewall-rules delete jfr-lab-ssh jfr-lab-nfs --quiet
    gcloud compute networks subnets delete jfr-lab --region=us-central1 --quiet
    gcloud compute networks delete jfr-lab --quiet

To delete the bucket with all copies of the job folders and the images too:

.. code-block:: bash

    PROJECT=$(gcloud config get-value project)
    gcloud storage rm --recursive gs://jfr-lab-$PROJECT
    gcloud artifacts repositories delete jfr-lab --location=us-central1 --quiet
