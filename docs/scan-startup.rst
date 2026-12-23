Example: How a Skymap Scanner Scan Starts
=========================================

This is an example specific to the Skymap Scanner (skyscan) workflow. Other EWMS workflows may start differently.

Each scan is one Kubernetes job. Its pod prepares the event, requests an EWMS workflow, then runs the scanner server. The workers run outside of the pod and cannot reach S3, so EWMS delivers the event's ``startup.json`` to them.

.. code-block:: text

    K8S POD (one step at a time)                S3              EWMS + WORKERS
    ============================                ==              ==============

    1. init-startup-json   [scanner image]
       | extract the event
       | write /common-space/startup.json
       | exit, no queue connection
       v
    2. init-s3             [SkyDriver image]
       | upload startup.json -----------------> stored
       | upload fails: scan stops here            :
       v                                          :
    3. init-ewms           [SkyDriver image]      :
       | check no workflow exists yet             :
       | create presigned GET URL                 :
       | request workflow ------------------------:-----> workflow created
       |   (input_files = [URL])                  :         |            |
       | save workflow ID in SkyDriver            :         v            v
       | wait for queues <------------------------:--- queues       TMS starts
       |                                          :    activated    taskforce
       | write /common-space/ewms.json            :                      |
       v                                          +---- download ------->|
    4. skyscan-server      [scanner image]                               v
       | load frames from startup.json                         HTCondor sends file
       | read ewms.json                                        to each worker
       | connect to queues                                               |
       |                                                                 v
       |                                                       pilot moves file into
       |                                                       {{DATA_HUB}}
       |                                                                 |
       |                                                                 v
       | send pixels ------------- to-client-queue ----------> scanner client runs
       | collect results <-------- from-client-queue --------- with startup.json
       v
    5. final result sent to SkyDriver; pod finishes

Steps 1-3 are Kubernetes init containers and step 4 is the pod's main container. All of them share files in ``/common-space``.

Why the Order Matters
---------------------

Kubernetes starts each init container only after the previous one succeeds. So:

- ``startup.json`` is in S3 before the workflow is requested. The EWMS Task Management Service (TMS) downloads the file when it starts the taskforce, so the file must already be there.
- ``ewms.json``, which tells the server how to connect to the queues, exists before the server starts.
- The server loads the event from the same ``startup.json`` that the workers get, so the event is only extracted once.

Only the pod and the TMS connect to S3.

What Can Overlap
----------------

After the workflow is requested, the pod and EWMS run independently. Workers may be ready before the server is. In that case, they wait for pixels on the queue.

If a Step Fails
---------------

The pod is not retried in place. If an init container fails, the containers after it never start.

.. list-table::
   :header-rows: 1

   * - Failed step
     - Result
     - Is a workflow left running?
   * - 1. ``init-startup-json``
     - The scan stops.
     - No, it was not requested yet.
   * - 2. ``init-s3``
     - The upload is retried a few times, then the scan stops.
     - No, it was not requested yet.
   * - 3. ``init-ewms``
     - The scan stops.
     - Possibly, if it failed after requesting the workflow.
   * - 4. ``skyscan-server``
     - The scan stops.
     - Yes, until it is aborted.

If Kubernetes killed a container in any of these steps (for example, for using too much memory), SkyDriver's watchdog aborts the scan and starts a replacement rescan. It only does this for recent scans, and stops after too many recent rescans. It does not restart scans whose container failed with an ordinary error.
