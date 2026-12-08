package com.commitlog.replication;

/** Role of this broker's local replica for one partition. */
public enum ReplicaRole {
    LEADER,
    FOLLOWER,
    OFFLINE
}
