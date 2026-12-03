package dsoc.consensus;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.MessageLite;
import dsoc.protocol.statemachine.v1.AcknowledgeHandoff;
import dsoc.protocol.statemachine.v1.AcquireLease;
import dsoc.protocol.statemachine.v1.Command;
import dsoc.protocol.statemachine.v1.CreateShardMap;
import dsoc.protocol.statemachine.v1.GetOwner;
import dsoc.protocol.statemachine.v1.GetShardMap;
import dsoc.protocol.statemachine.v1.JoinShardMap;
import dsoc.protocol.statemachine.v1.LeaveShardMap;
import dsoc.protocol.statemachine.v1.CommandResult;
import dsoc.protocol.statemachine.v1.Query;
import dsoc.protocol.statemachine.v1.QueryResult;
import dsoc.protocol.statemachine.v1.RegisterCompareAndSet;
import dsoc.protocol.statemachine.v1.RegisterRead;
import dsoc.protocol.statemachine.v1.RegisterWrite;
import dsoc.protocol.statemachine.v1.ReleaseLease;
import dsoc.protocol.statemachine.v1.RenewLease;
import dsoc.protocol.statemachine.v1.RenewMembership;
import dsoc.protocol.statemachine.v1.StateDigestRequest;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.thirdparty.com.google.protobuf.UnsafeByteOperations;

/**
 * Builds Ratis messages for state-machine commands and queries, and decodes their replies. Used by
 * Ratis clients (tests and tools) until the client API (ROADMAP M6) exists.
 */
public final class CoordinationMessages {

    private CoordinationMessages() {}

    public static Message write(String key, ByteString value) {
        return toMessage(Command.newBuilder()
                .setRegisterWrite(RegisterWrite.newBuilder().setKey(key).setValue(value))
                .build());
    }

    public static Message write(String key, String value) {
        return write(key, ByteString.copyFromUtf8(value));
    }

    /** Writes only if the register's revision is {@code expectedRevision} (0 = must not exist). */
    public static Message compareAndSet(String key, long expectedRevision, ByteString value) {
        return toMessage(Command.newBuilder()
                .setRegisterCompareAndSet(RegisterCompareAndSet.newBuilder()
                        .setKey(key)
                        .setExpectedRevision(expectedRevision)
                        .setValue(value))
                .build());
    }

    public static Message acquireLease(String resource, String owner, long durationMs) {
        return toMessage(Command.newBuilder()
                .setAcquireLease(AcquireLease.newBuilder().setResource(resource).setOwner(owner).setDurationMs(durationMs))
                .build());
    }

    public static Message renewLease(String resource, long token) {
        return toMessage(Command.newBuilder()
                .setRenewLease(RenewLease.newBuilder().setResource(resource).setToken(token))
                .build());
    }

    public static Message releaseLease(String resource, long token) {
        return toMessage(Command.newBuilder()
                .setReleaseLease(ReleaseLease.newBuilder().setResource(resource).setToken(token))
                .build());
    }

    public static Message getOwner(String resource) {
        return toMessage(Query.newBuilder().setGetOwner(GetOwner.newBuilder().setResource(resource)).build());
    }

    public static Message createShardMap(String name, int shardCount, int maxConcurrentMoves) {
        return toMessage(Command.newBuilder().setCreateShardMap(CreateShardMap.newBuilder()
                .setName(name).setShardCount(shardCount).setMaxConcurrentMoves(maxConcurrentMoves)).build());
    }

    public static Message joinShardMap(String map, String member, long durationMs) {
        return toMessage(Command.newBuilder().setJoinShardMap(
                JoinShardMap.newBuilder().setMap(map).setMember(member).setDurationMs(durationMs)).build());
    }

    public static Message renewMembership(String map, String member, long token) {
        return toMessage(Command.newBuilder().setRenewMembership(
                RenewMembership.newBuilder().setMap(map).setMember(member).setToken(token)).build());
    }

    public static Message leaveShardMap(String map, String member, long token) {
        return toMessage(Command.newBuilder().setLeaveShardMap(
                LeaveShardMap.newBuilder().setMap(map).setMember(member).setToken(token)).build());
    }

    public static Message acknowledgeHandoff(String map, int shard, long token) {
        return toMessage(Command.newBuilder().setAcknowledgeHandoff(
                AcknowledgeHandoff.newBuilder().setMap(map).setShard(shard).setToken(token)).build());
    }

    public static Message getShardMap(String map) {
        return toMessage(Query.newBuilder().setGetShardMap(GetShardMap.newBuilder().setMap(map)).build());
    }

    public static Message read(String key) {
        return toMessage(Query.newBuilder().setRegisterRead(RegisterRead.newBuilder().setKey(key)).build());
    }

    public static Message digest() {
        return toMessage(Query.newBuilder().setStateDigest(StateDigestRequest.getDefaultInstance()).build());
    }

    public static CommandResult commandResult(Message reply) throws InvalidProtocolBufferException {
        return CommandResult.parseFrom(reply.getContent().asReadOnlyByteBuffer());
    }

    public static QueryResult queryResult(Message reply) throws InvalidProtocolBufferException {
        return QueryResult.parseFrom(reply.getContent().asReadOnlyByteBuffer());
    }

    /** Wraps raw bytes, for sending deliberately malformed commands in tests. */
    public static Message raw(byte[] bytes) {
        return Message.valueOf(UnsafeByteOperations.unsafeWrap(bytes));
    }

    private static Message toMessage(MessageLite message) {
        return raw(message.toByteArray());
    }
}
