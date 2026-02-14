import sys
from utils import *
from syncRepo import syncRepo
from startKafkaCluster import startKafkaCluster
from startKafkaCluster import KafkaDeployWarmupTime
from stopProducers import stopProducers
from stopKafkaCluster import stopKafkaCluster
from multiprocessing import Process
import signal


"""
This is a basic run experiment template for Kafka queries. Prerequisites:

1. The working directory to run this script must be in the scripts/ folder
2. Must be at root node to run this script (with ssh access to all other nodes)

Usage: python3 runExperiment.py <queryName> <configFilePath>
e.g. python3 runExperiment.py nexmark_query1 nexmarkJson/query1.json
"""

# How aften to check the status of all components and apply timeline actions
ExecutionLoopInterval = 5  # in seconds

# Allowed query names
allowedQueries = {
    "nexmark_query1",
    "nexmark_query2",
    "nexmark_query3",
    "nexmark_query4",
    "nexmark_query4_modified",
    "nexmark_query5",
    "nexmark_query6",
    "nexmark_query6_modified",
    "nexmark_query7",
    "nexmark_query8",
}


# Execute an experiment for a given query with the provided JSON config file.
# This is safe to be called multiple times for various experiments (sequentially)
def runExperiment(
    queryName: str,
    jsonPath: str,
    resultKeyword: str,
) -> None:

    ###########################################################################
    #                          Read and validate config
    ###########################################################################

    configMap = readJsonFile(jsonPath)

    # Work directory
    workDir = getJsonConfigByKey(configMap, "WorkDir")

    # Full path for the config JSON file as input for other scripts - other
    # scripts could use different working directories
    jsonPath = f"{workDir}/scripts/{jsonPath}"

    # All nodes involved in the experiment
    allNodeIPs = getJsonConfigByKey(configMap, "AllNodeIPs")

    # Kafka broker nodes
    kafkaClusterIPs = getJsonConfigByKey(configMap, "KafkaClusterIPs")

    # Kafka producer nodes
    producerIPs = getJsonConfigByKey(configMap, "ProducerIPs")

    # Worker nodes
    workerIPs = getJsonConfigByKey(configMap, "WorkerIPs")

    # Total experiment duration
    totalRuntimeSeconds = getJsonConfigByKeyWithDefault(
        configMap, "TotalRuntimeSeconds", 300
    )

    # Reconfiguration settings. If list empty, no reconfiguration will be applied
    reconfigurations = parseReconfigurationSettings(configMap)

    # Read reconfig protocol
    reconfigProtocol = getJsonConfigByKeyWithDefault(
        configMap, "ReconfigProtocol", "stop-and-restart"
    )

    # Read lazy protocol settings
    lazyProtocolVersion = getJsonConfigByKeyWithDefault(
        configMap, "LazyProtocolVersion", "basic"
    )

    # Set initial custom task placement if list empty, use random placement
    initialCustomTaskPlacement = getJsonConfigByKeyWithDefault(
        configMap, "InitialCustomTaskPlacement", []
    )

    # Validate the JSON input
    validateConfigJsonInput(
        queryName,
        allNodeIPs,
        kafkaClusterIPs,
        producerIPs,
        workerIPs,
        reconfigProtocol,
        lazyProtocolVersion,
        configMap,
    )

    ###########################################################################
    #                       Register the signal handler
    ###########################################################################

    # Register Ctrl+C handler to clean up on interrupt
    signal.signal(
        signal.SIGINT,
        lambda sig, frame: cleanUp(producerIPs, kafkaClusterIPs, allNodeIPs, workDir),
    )

    ###########################################################################
    #                             Run the experiment
    ###########################################################################

    try:
        print(f"[INFO] Starting experiment for query {queryName} ...")
        runExperimentImpl(
            queryName,
            jsonPath,
            workDir,
            allNodeIPs,
            kafkaClusterIPs,
            producerIPs,
            workerIPs,
            totalRuntimeSeconds,
            reconfigurations,
            initialCustomTaskPlacement,
            reconfigProtocol,
            lazyProtocolVersion,
            resultKeyword,
        )
    except Exception as e:
        print(f"[ERROR] Experiment failed with exception: {e}")
        cleanUp(producerIPs, kafkaClusterIPs, allNodeIPs, workDir)

    ###########################################################################
    #                       Unregister the signal handler
    ###########################################################################

    # Let the process return back to default signal handling since the clean up
    # is already executed
    signal.signal(signal.SIGINT, signal.SIG_DFL)


def runExperimentImpl(
    queryName: str,
    jsonPath: str,
    workDir: str,
    allNodeIPs: list[str],
    kafkaClusterIPs: list[str],
    producerIPs: list[str],
    workerIPs: list[str],
    totalRuntimeSeconds: int,
    reconfigurations: list[Reconfig],
    initialCustomTaskPlacement: list[str],
    reconfigProtocol: str,
    lazyProtocolVersion: str,
    resultKeyword: str,
) -> None:

    ###########################################################################
    #               Clean up before experiment (not necessary)
    ###########################################################################

    # Clean up any existing components from previous runs
    cleanUp(producerIPs, kafkaClusterIPs, allNodeIPs, workDir)

    ###########################################################################
    #                  Update config scripts before SyncRepo
    ###########################################################################

    # Update config files if needed
    print("\n============================================================")
    print("                   Updating config files...")
    print("============================================================")

    # - Update the coordinator address to local IP (Coordinator must be started
    #   locally)
    updateCoordinatorAddrInConfigYaml(f"{workDir}/config.yaml", allNodeIPs)

    # - Update task placement config if needed
    # If no custom task placement provided, random placement will be used
    if initialCustomTaskPlacement:
        print("[Placement INFO] Using custom task placement")
        writeCustomTaskPlacementTxt(workDir, initialCustomTaskPlacement)
        updateConfigYamlFile(f"{workDir}/config.yaml", "TaskPlacementPolicy", "custom")
    else:
        print("[Placement INFO] Using random task placement")
        updateConfigYamlFile(f"{workDir}/config.yaml", "TaskPlacementPolicy", "random")

    # - Update reconfig policy
    updateConfigYamlFile(f"{workDir}/config.yaml", "ReconfigProtocol", reconfigProtocol)

    # - Update state backend
    updateConfigYamlFile(
        f"{workDir}/config.yaml", "LazyProtocolVersion", lazyProtocolVersion
    )

    ###########################################################################
    #                          Sync repo to all nodes
    ###########################################################################

    # Sync the required executables/scripts/configs to all nodes (overwrite)
    syncRepo(allNodeIPs, workDir)

    ###########################################################################
    #                           Start Kafka cluster
    ###########################################################################

    # Start Kafka cluster - cluster is monitored within the background process.
    # If any broker fails, the whole Kafka cluster will be shut down
    kafkaClusterProc = runFuncAsync(
        startKafkaClusterWrapper, kafkaClusterIPs, workDir, False
    )
    sleepWithLogging(KafkaDeployWarmupTime + 5, printLog=False)

    ###########################################################################
    #                         Deploy and run the query
    ###########################################################################

    # Deploy and run the query. procsToWait tracks all started long-running
    # processes to wait e.g. cooridnator, workers, producers
    procsToWait = []

    # 1. Start Coordinator - Coordinator must be started locally
    print("\n============================================================")
    print("                     Start Coordinator...")
    print("============================================================")
    cmd = f"cd {workDir} && ./bin/coordinator {queryName} {jsonPath}"
    coordinatorProc = runCmdAsync(cmd)
    procsToWait.append(coordinatorProc)
    print("[INFO] Starting coordinator...")
    sleepWithLogging(3, printIntervalSeconds=1)

    # 2. Start all workers
    print("\n============================================================")
    print("                       Start Workers...")
    print("============================================================")
    dataPlanePortBase = 9001
    controlPlanePortBase = 8001
    for i, workerIP in enumerate(workerIPs):
        cmd = f"cd {workDir} && ./bin/worker {dataPlanePortBase + i} {controlPlanePortBase + i} {queryName} {jsonPath}"
        workerProc = runSSHCmdAsync(workerIP, cmd)
        procsToWait.append(workerProc)
        # Ensure the workers are successfully started in order
        time.sleep(2)
    print("[INFO] Starting all workers...")
    sleepWithLogging(3, printIntervalSeconds=1)

    # 3. Submit the query
    print("\n============================================================")
    print("                     Submit the query...")
    print("============================================================")
    cmd = f"cd {workDir} && ./bin/client deploy"
    clientProc = runCmdSync(cmd)
    if clientProc.returncode != 0:
        raise Exception("Client failed to submit the query")

    ###########################################################################
    #                           Start Kafka producers
    ###########################################################################

    # Start the Kafka producers to generate data
    print("\n============================================================")
    print("                   Start Kafka producers...")
    print("============================================================")
    if queryName.startswith("nexmark_"):
        for i, producerIP in enumerate(producerIPs):
            cmd = f"cd {workDir} && ./bin/nexmarkKafkaProducer {jsonPath} {i}"
            producerProc = runSSHCmdAsync(producerIP, cmd)
            procsToWait.append(producerProc)
    else:
        # TODO
        raise Exception(f"Unsupported query name: {queryName}")
    print("[INFO] All producers started")
    sleepWithLogging(3, printIntervalSeconds=1)

    ###########################################################################
    #                           Main execution loop
    ###########################################################################

    # Monitor all components until the experiment duration is reached
    # 1. Check all existing processes if any of them is failed
    # 2. Check elapsed time to trigger rescaling action if needed
    # 3. Shut down and clean up after experiment duration is reached
    # 4. Monitor loop is executed at configured interval
    print("\n============================================================")
    print("                     Running experiment...")
    print("============================================================")
    start = time.time()
    experimentSucceeded = True
    reconfigIdx = 0
    while True:

        # Check all started processes and identify failure if exists. Note that
        # Ctrl-C is also eventually identified here to exit the loop
        if findFailure(procsToWait, kafkaClusterProc):
            experimentSucceeded = False
            break

        # Exit if experiment duration is reached
        elapsed = int(time.time() - start)
        if elapsed >= totalRuntimeSeconds:
            print("[INFO] Experiment duration reached, stopping all components...")
            break

        # Trigger reconfiguration actions if needed
        if (
            reconfigIdx < len(reconfigurations)
            and elapsed >= reconfigurations[reconfigIdx].triggerTimeSeconds
        ):
            triggerReconfiguration(reconfigurations[reconfigIdx], workDir)
            reconfigIdx += 1

        print(
            f"[INFO] Experiment running... Elapsed time: {elapsed}/{totalRuntimeSeconds} seconds"
        )
        time.sleep(ExecutionLoopInterval)

    ###########################################################################
    #                          Store experiment results
    ###########################################################################

    # Move metric DB and needed logs to a separate folder otherwise they will
    # be removed in the clean up step
    if experimentSucceeded:

        print("\n============================================================")
        print("                       Store results...")
        print("============================================================")
        # Move local metricDB to scripts/results/<queryName>_<keyword>
        moveMetricDBToResults(workDir, queryName, resultKeyword)

    ###########################################################################
    #                               Final clean up
    ###########################################################################

    # Clean up
    cleanUp(producerIPs, kafkaClusterIPs, allNodeIPs, workDir)

    # Make sure all started processes are exited for graceful termination
    for proc in procsToWait:
        proc.wait()
    kafkaClusterProc.join()

    print("\n============================================================")
    print("runExperiment() completed - all processes exited and cleaned up")
    print("============================================================")


# Check if all started processes are still running
def findFailure(
    procs: list[subprocess.Popen],
    kafkaClusterProc: Process,
) -> bool:

    # Check all subprocess.Popen processes
    for proc in procs:
        returnCode = proc.poll()
        if returnCode is not None:
            print(
                f"[ERROR] A process (e.g. coordinator, worker, producer) exited with code {returnCode}, stopping all..."
            )
            return True

    # Check the multiprocessing.Process
    if not kafkaClusterProc.is_alive():
        print("[ERROR] Kafka cluster process exited, stopping all...")
        return True
    return False


# Helper to shut down all components and clean up
# 1. Stop all producers
# 2. Shut down coordinator (this will automatically terminate all workers)
# 3. Stop Kafka cluster
# 4. Clear the /data folder in all nodes
def cleanUp(
    producerIPs: list[str],
    kafkaClusterIPs: list[str],
    allNodeIPs: list[str],
    workDir: str,
) -> None:
    print("\n============================================================")
    print("      [CLEANUP INFO] Cleaning up all components...")
    print("============================================================")

    # Shut down all producers
    print("\n[CLEANUP INFO][Progress 1/4] Stopping all producers...")
    stopProducers(producerIPs, workDir)

    # Shut down coordinator - this will automatically terminate all workers
    print("\n[CLEANUP INFO][Progress 2/4] Shutting down coordinator and workers...")
    shutdownCoordinator()

    # Shut down Kafka cluster
    print("\n[CLEANUP INFO][Progress 3/4] Stopping Kafka cluster...")
    stopKafkaCluster(kafkaClusterIPs, workDir)

    # Clear the /data folder in all nodes
    print("\n[CLEANUP INFO][Progress 4/4] Cleaning up data folders in all nodes...")
    cmd = f"rm -rf {workDir}/data"
    for ip in allNodeIPs:
        runSSHCmdSync(ip, cmd)
    print("[CLEANUP INFO] Clean up done!\n")


def startKafkaClusterWrapper(
    kafkaClusterIPs: list[str], workDir: str, printKafkaLog: bool = True
) -> None:
    # multiprocessing passes the signal handler to child processes, so we need to
    # ignore ctrl-c signals in this wrapper function to avoid duplicate handling
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    startKafkaCluster(kafkaClusterIPs, workDir, printKafkaLog)


if __name__ == "__main__":

    if len(sys.argv) != 4:
        print(
            "Usage: python3 runExperiment.py <queryName> <configFilePath> <resultKeyword>"
        )
        sys.exit(1)

    queryName = sys.argv[1]
    if queryName not in allowedQueries:
        print(f"Error: queryName must be one of {allowedQueries}")
        sys.exit(1)
    jsonPath = sys.argv[2]
    resultKeyword = sys.argv[3]

    runExperiment(queryName, jsonPath, resultKeyword)
