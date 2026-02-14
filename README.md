

# Instructions to deploy a dataflow


### __1. Define the dataflow__

   Define the streaming query at `user/user.go`. You can start with the example query at `query/examples`.

### __2. Compile__

Compile Coordinator, Worker, Client along with the user-defined query.
```
// cd to root directory of the repo
make
```

### __3. Start Coordinator__

The first step is to start the Coordinator for the system. The Coordinator listening endpoints (i) Control plane addr, (ii) API addr, and (iii) Metric collector addr can be configured in config.yaml file.

```
./bin/coordinator
```

### __4. Start Workers__

Now add Workers to the system. Each Worker can hold 1 task (an instance of the operator), so the total number of Workers added should >= total parallelism of the dataflow. To start each Worker, we need to specify (i) data-plane-port and (ii) state-comm-port as command line parameters.

```
./bin/worker [data-plane-port] [state-comm-port]
```

Each Worker automically register themselves to Coordinator.

### __5. Deploy the dataflow__

To deploy the job, we use Client to request the Coordinator. Since the dataflow is already compiled and embedded within Coordinator and Worker, Client simply notifies the Coordinator to run the job.
```
./bin/client
```
