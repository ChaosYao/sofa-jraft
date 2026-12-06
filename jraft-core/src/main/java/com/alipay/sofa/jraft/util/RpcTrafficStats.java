/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.alipay.sofa.jraft.util;

import java.util.concurrent.atomic.LongAdder;

import com.google.protobuf.Message;

/**
 * Process-wide, application-level RPC traffic counters.
 *
 * <p>Counts the serialized protobuf size of every RPC message this JVM receives (rx) or
 * sends (tx), on both the server side (requests in / responses out) and the client side
 * (requests out / responses in). Transport framing (gRPC/HTTP2, TCP/IP) and anything a
 * sidecar adds afterwards are NOT included, so the numbers are independent of how the
 * traffic is routed outside the process.
 *
 * <p>The RPC implementation is responsible for calling {@link #recordRx} / {@link #recordTx};
 * currently only the gRPC implementation does.
 */
public final class RpcTrafficStats {

    private static final LongAdder RX_BYTES = new LongAdder();
    private static final LongAdder TX_BYTES = new LongAdder();

    private RpcTrafficStats() {
    }

    /** Record a message received by this process. Non-protobuf objects are ignored. */
    public static void recordRx(final Object msg) {
        if (msg instanceof Message) {
            // getSerializedSize() is memoized by protobuf and reused by the marshaller, so this is cheap.
            RX_BYTES.add(((Message) msg).getSerializedSize());
        }
    }

    /** Record a message sent by this process. Non-protobuf objects are ignored. */
    public static void recordTx(final Object msg) {
        if (msg instanceof Message) {
            TX_BYTES.add(((Message) msg).getSerializedSize());
        }
    }

    /** Cumulative bytes received since JVM start. */
    public static long rxBytes() {
        return RX_BYTES.sum();
    }

    /** Cumulative bytes sent since JVM start. */
    public static long txBytes() {
        return TX_BYTES.sum();
    }
}
