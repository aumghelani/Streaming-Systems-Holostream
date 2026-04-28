# Cluster Deployment

The project includes two scripts to deploy it on cloudlab clusters

```
cluster_distribute.sh
cluster_cleanup.sh
```

It is assumed that the cluster has 4 nodes. Node 0 is assumed to be the coordinator and where the scripts will be run from, and the other 3 nodes are the workers.

## Prerequisites

### Go 
---

Ensure that go is installed with the following commands

```
cd ~
wget https://go.dev/dl/go1.25.6.linux-amd64.tar.gzsudo 
tar -C /usr/local -xzf go1.25.6.linux-amd64.tar.gz
rm -rf go1.25.6.linux-amd64.tar.gz
export PATH=$PATH:/usr/local/go/bin
source ~/.profile
go version
```

### Script permissions
---

Ensure that you have the correct permissions for running the scripts. If not, you can run the following

```
chmod +x cluster_distribute.sh cluster_cleanup.sh
```

### SSH
---

You need to make sure that ssh keys are set up to be able to ssh commands into other nodes. Use the following to command to verify if needed

```
ssh -n <node_name> "hostname"
```

It should have matching node name to the one specified, if ssh is setup correctly.

#### SSH agent

To make it easier to run the scripts, without having to constantly specify ssh key passphrase, either use an ssh key without a passphrase, or use the ssh-agent with the following

```
eval `ssh-agent -s`
ssh-add ~/.ssh/id_ed25519  # if that is your key name, or id_rsa
```

## Running scripts

The scripts must be run on node 0 to ensure it is the coordinator.

The distribute script requires the username of the user running the script to ensure correct paths, and requires the number of workers to start.

It will handle distribution of the workers to the nodes in a round robin fashion.

If you want to change the query to run, you will have to change the `user/user.go` to specify a different query.

```
./cluster_distribute.sh <user_name> <num_workers>
```

This will distribute the workers. After which you will start the client executable, running 

```
./bin/client deploy config.yaml
```

Each workers' log will be stored on node.

To stop the workers safely run 

```
./cluster_cleanup.sh <user_name>
```

This will stop the coordinator and all the workers
