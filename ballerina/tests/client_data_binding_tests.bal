// Copyright (c) 2026 WSO2 LLC. (http://www.wso2.org).
//
// WSO2 LLC. licenses this file to you under the Apache License,
// Version 2.0 (the "License"); you may not use this file except
// in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

import ballerina/lang.runtime;
import ballerina/test;

type ClientBindingAddress record {|
    string city;
    string country;
|};

type ClientBindingPerson record {|
    string name;
    int age;
    ClientBindingAddress address;
|};

type ClientBindingFlatRecord record {|
    string name;
    int age;
|};

type ClientBindingIncompatibleRecord record {|
    string name;
    int age;
    string requiredExtraField;
|};

isolated function publishToQueue(string queueName, anydata payload) returns error? {
    MessageProducer producer = check new (BROKER_URL, {...connectionConfig()});
    check producer->send({payload}, {queueName});
    check producer->close();
}

isolated function newBindingConsumer(string queueName) returns MessageConsumer|error =>
    new (BROKER_URL, {
    messageVpn: MESSAGE_VPN,
    auth: {username: BROKER_USERNAME, password: BROKER_PASSWORD},
    subscriptionConfig: {queueName}
});

// ========================================
// Positive cases: all run sequentially against the single shared `BINDING_CLIENT_POSITIVE_QUEUE`
// (each test fully publishes, receives, and closes before returning, leaving the queue empty for the
// next case). The `dependsOn` chain makes that ordering explicit.
// ========================================
@test:Config {groups: ["client", "databinding"]}
function testClientBindStringPayload() returns error? {
    check publishToQueue(BINDING_CLIENT_POSITIVE_QUEUE, "hello-client-binding");
    MessageConsumer consumer = check newBindingConsumer(BINDING_CLIENT_POSITIVE_QUEUE);
    record {|*Message; string payload;|}? msg = check consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    check consumer->close();

    test:assertTrue(msg is record {|*Message; string payload;|}, "Should receive a message");
    if msg is record {|*Message; string payload;|} {
        test:assertEquals(msg.payload, "hello-client-binding");
    }
}

@test:Config {groups: ["client", "databinding"], dependsOn: [testClientBindStringPayload]}
function testClientBindIntPayload() returns error? {
    check publishToQueue(BINDING_CLIENT_POSITIVE_QUEUE, 99);
    MessageConsumer consumer = check newBindingConsumer(BINDING_CLIENT_POSITIVE_QUEUE);
    record {|*Message; int payload;|}? msg = check consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    check consumer->close();

    test:assertTrue(msg is record {|*Message; int payload;|}, "Should receive a message");
    if msg is record {|*Message; int payload;|} {
        test:assertEquals(msg.payload, 99);
    }
}

@test:Config {groups: ["client", "databinding"], dependsOn: [testClientBindIntPayload]}
function testClientBindFloatPayload() returns error? {
    check publishToQueue(BINDING_CLIENT_POSITIVE_QUEUE, <float>7.25);
    MessageConsumer consumer = check newBindingConsumer(BINDING_CLIENT_POSITIVE_QUEUE);
    record {|*Message; float payload;|}? msg = check consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    check consumer->close();

    test:assertTrue(msg is record {|*Message; float payload;|}, "Should receive a message");
    if msg is record {|*Message; float payload;|} {
        test:assertEquals(msg.payload, <float>7.25);
    }
}

@test:Config {groups: ["client", "databinding"], dependsOn: [testClientBindFloatPayload]}
function testClientBindDecimalPayload() returns error? {
    check publishToQueue(BINDING_CLIENT_POSITIVE_QUEUE, 5.5d);
    MessageConsumer consumer = check newBindingConsumer(BINDING_CLIENT_POSITIVE_QUEUE);
    record {|*Message; decimal payload;|}? msg = check consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    check consumer->close();

    test:assertTrue(msg is record {|*Message; decimal payload;|}, "Should receive a message");
    if msg is record {|*Message; decimal payload;|} {
        test:assertEquals(msg.payload, 5.5d);
    }
}

@test:Config {groups: ["client", "databinding"], dependsOn: [testClientBindDecimalPayload]}
function testClientBindBooleanPayload() returns error? {
    check publishToQueue(BINDING_CLIENT_POSITIVE_QUEUE, false);
    MessageConsumer consumer = check newBindingConsumer(BINDING_CLIENT_POSITIVE_QUEUE);
    record {|*Message; boolean payload;|}? msg = check consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    check consumer->close();

    test:assertTrue(msg is record {|*Message; boolean payload;|}, "Should receive a message");
    if msg is record {|*Message; boolean payload;|} {
        test:assertEquals(msg.payload, false);
    }
}

@test:Config {groups: ["client", "databinding"], dependsOn: [testClientBindBooleanPayload]}
function testClientBindBytesPayload() returns error? {
    check publishToQueue(BINDING_CLIENT_POSITIVE_QUEUE, "client-bytes-binding".toBytes());
    MessageConsumer consumer = check newBindingConsumer(BINDING_CLIENT_POSITIVE_QUEUE);
    record {|*Message; byte[] payload;|}? msg = check consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    check consumer->close();

    test:assertTrue(msg is record {|*Message; byte[] payload;|}, "Should receive a message");
    if msg is record {|*Message; byte[] payload;|} {
        test:assertEquals(msg.payload, "client-bytes-binding".toBytes());
    }
}

@test:Config {groups: ["client", "databinding"], dependsOn: [testClientBindBytesPayload]}
function testClientBindXmlPayload() returns error? {
    xml orderXml = xml `<order><id>7</id></order>`;
    check publishToQueue(BINDING_CLIENT_POSITIVE_QUEUE, orderXml);
    MessageConsumer consumer = check newBindingConsumer(BINDING_CLIENT_POSITIVE_QUEUE);
    record {|*Message; xml payload;|}? msg = check consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    check consumer->close();

    test:assertTrue(msg is record {|*Message; xml payload;|}, "Should receive a message");
    if msg is record {|*Message; xml payload;|} {
        test:assertEquals(msg.payload.toString(), orderXml.toString());
    }
}

@test:Config {groups: ["client", "databinding"], dependsOn: [testClientBindXmlPayload]}
function testClientBindJsonPayload() returns error? {
    json orderJson = {name: "client-json-order", tags: ["x", "y"]};
    check publishToQueue(BINDING_CLIENT_POSITIVE_QUEUE, orderJson);
    MessageConsumer consumer = check newBindingConsumer(BINDING_CLIENT_POSITIVE_QUEUE);
    record {|*Message; json payload;|}? msg = check consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    check consumer->close();

    test:assertTrue(msg is record {|*Message; json payload;|}, "Should receive a message");
    if msg is record {|*Message; json payload;|} {
        test:assertEquals(msg.payload, orderJson);
    }
}

@test:Config {groups: ["client", "databinding"], dependsOn: [testClientBindJsonPayload]}
function testClientBindFlatRecordPayload() returns error? {
    ClientBindingFlatRecord flatRecord = {name: "Dana", age: 22};
    check publishToQueue(BINDING_CLIENT_POSITIVE_QUEUE, flatRecord);
    MessageConsumer consumer = check newBindingConsumer(BINDING_CLIENT_POSITIVE_QUEUE);
    record {|*Message; ClientBindingFlatRecord payload;|}? msg = check consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    check consumer->close();

    test:assertTrue(msg is record {|*Message; ClientBindingFlatRecord payload;|}, "Should receive a message");
    if msg is record {|*Message; ClientBindingFlatRecord payload;|} {
        test:assertEquals(msg.payload, flatRecord);
    }
}

@test:Config {groups: ["client", "databinding"], dependsOn: [testClientBindFlatRecordPayload]}
function testClientBindNestedRecordPayload() returns error? {
    ClientBindingPerson person = {name: "Erin", age: 35, address: {city: "Kandy", country: "LK"}};
    check publishToQueue(BINDING_CLIENT_POSITIVE_QUEUE, person);
    MessageConsumer consumer = check newBindingConsumer(BINDING_CLIENT_POSITIVE_QUEUE);
    record {|*Message; ClientBindingPerson payload;|}? msg = check consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    check consumer->close();

    test:assertTrue(msg is record {|*Message; ClientBindingPerson payload;|}, "Should receive a message");
    if msg is record {|*Message; ClientBindingPerson payload;|} {
        test:assertEquals(msg.payload, person);
    }
}

@test:Config {groups: ["client", "databinding"], dependsOn: [testClientBindNestedRecordPayload]}
function testClientBindMapPayload() returns error? {
    map<Value> orderMap = {id: 3, active: false, tags: {k: "v"}};
    check publishToQueue(BINDING_CLIENT_POSITIVE_QUEUE, orderMap);
    MessageConsumer consumer = check newBindingConsumer(BINDING_CLIENT_POSITIVE_QUEUE);
    record {|*Message; map<Value> payload;|}? msg = check consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    check consumer->close();

    test:assertTrue(msg is record {|*Message; map<Value> payload;|}, "Should receive a message");
    if msg is record {|*Message; map<Value> payload;|} {
        test:assertEquals(msg.payload, orderMap);
    }
}

// ========================================
// Negative cases: each keeps its own dedicated queue (NOT shared with anything else, including the
// positive queue above). A failed data-binding attempt leaves the message unacknowledged, so it may
// be redelivered - sharing a queue would let a poisoned message leak into an unrelated later test.
// ========================================
@test:Config {groups: ["client", "databinding", "negative"]}
function testClientBindMismatchIntSentStringExpected() returns error? {
    check publishToQueue(BINDING_CLIENT_MISMATCH_STRING_QUEUE, 42);
    MessageConsumer consumer = check newBindingConsumer(BINDING_CLIENT_MISMATCH_STRING_QUEUE);
    record {|*Message; string payload;|}|Error? result = consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    check consumer->close();

    test:assertTrue(result is Error, "Binding a BytesMessage to 'string' should fail");
    if result is Error {
        test:assertEquals(result.message(),
                "Data binding failed: Cannot bind BytesMessage to type 'string'. Use TextMessage for string/xml payloads");
    }
}

@test:Config {groups: ["client", "databinding", "negative"]}
function testClientBindMismatchClientAckRejects() returns error? {
    check publishToQueue(BINDING_CLIENT_ACK_MISMATCH_QUEUE, "not-an-int");
    MessageConsumer consumer = check new (BROKER_URL, {
        messageVpn: MESSAGE_VPN,
        auth: {username: BROKER_USERNAME, password: BROKER_PASSWORD},
        subscriptionConfig: {queueName: BINDING_CLIENT_ACK_MISMATCH_QUEUE, ackMode: CLIENT_ACK}
    });
    record {|*Message; int payload;|}|Error? result = consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    check consumer->close();
    test:assertTrue(result is Error, "Binding a TextMessage to 'int' should fail");

    // An unsettled message goes back to the queue when the consumer closes.
    MessageConsumer checker = check newBindingConsumer(BINDING_CLIENT_ACK_MISMATCH_QUEUE);
    Message? leftover = check checker->receive(2);
    check checker->close();
    test:assertTrue(leftover is (), "CLIENT_ACK consumer should reject a message that cannot be bound");
}

@test:Config {groups: ["client", "databinding", "negative"]}
function testClientBindMismatchClientAckReceiveNoWaitRejects() returns error? {
    check publishToQueue(BINDING_CLIENT_ACK_NOWAIT_MISMATCH_QUEUE, "not-an-int");
    MessageConsumer consumer = check new (BROKER_URL, {
        messageVpn: MESSAGE_VPN,
        auth: {username: BROKER_USERNAME, password: BROKER_PASSWORD},
        subscriptionConfig: {
            queueName: BINDING_CLIENT_ACK_NOWAIT_MISMATCH_QUEUE,
            ackMode: CLIENT_ACK
        }
    });
    record {|*Message; int payload;|}|Error? result = ();
    int attempts = 0;
    while result is () && attempts < 50 {
        result = consumer->receiveNoWait();
        if result is () {
            runtime:sleep(0.1);
        }
        attempts += 1;
    }
    check consumer->close();
    test:assertTrue(result is Error, "Binding a TextMessage to 'int' should fail");

    MessageConsumer checker = check newBindingConsumer(BINDING_CLIENT_ACK_NOWAIT_MISMATCH_QUEUE);
    Message? leftover = check checker->receive(2);
    check checker->close();
    test:assertTrue(leftover is (), "CLIENT_ACK consumer should reject a message that cannot be bound");
}

@test:Config {groups: ["client", "databinding", "negative"]}
function testClientBindMismatchStringSentIntExpected() returns error? {
    check publishToQueue(BINDING_CLIENT_MISMATCH_INT_QUEUE, "not-an-int");
    MessageConsumer consumer = check newBindingConsumer(BINDING_CLIENT_MISMATCH_INT_QUEUE);
    record {|*Message; int payload;|}|Error? result = consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    check consumer->close();

    test:assertTrue(result is Error, "Binding a TextMessage to 'int' should fail");
    if result is Error {
        test:assertEquals(result.message(),
                "Data binding failed: Cannot bind TextMessage to type 'int'. Expected 'string' or 'xml'");
    }
}

@test:Config {groups: ["client", "databinding", "negative"]}
function testClientBindMismatchIncompatibleRecord() returns error? {
    ClientBindingFlatRecord flatRecord = {name: "Frank", age: 50};
    check publishToQueue(BINDING_CLIENT_MISMATCH_RECORD_QUEUE, flatRecord);
    MessageConsumer consumer = check newBindingConsumer(BINDING_CLIENT_MISMATCH_RECORD_QUEUE);
    record {|*Message; ClientBindingIncompatibleRecord payload;|}|Error? result =
        consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    check consumer->close();

    test:assertTrue(result is Error, "Binding to a structurally incompatible record should fail");
    if result is Error {
        test:assertTrue(result.message().startsWith("Data binding failed: "),
                "Error message should indicate a data binding failure");
    }
}

// A closed subtype of `Message` that leaves out its optional fields.
type MinimalStringMessage record {|
    string payload;
    DeliveryMode deliveryMode = DIRECT;
|};

@test:Config {groups: ["client", "databinding"]}
function testClientBindClosedRecordWithoutOptionalFields() returns error? {
    MessageProducer producer = check new (BROKER_URL, {...connectionConfig()});
    check producer->send({
        payload: "closed-record",
        deliveryMode: PERSISTENT,
        messageId: "closed-record",
        dmqEligible: true,
        properties: {"source": "test"}
    }, {queueName: BINDING_CLIENT_RECORD_SHAPE_QUEUE});
    check producer->close();

    MessageConsumer consumer = check newBindingConsumer(BINDING_CLIENT_RECORD_SHAPE_QUEUE);
    MinimalStringMessage|Error? result = consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    check consumer->close();
    MinimalStringMessage? message = check result;
    if message is () {
        test:assertFail("Should receive a message");
    }
    test:assertEquals(message.payload, "closed-record");
    test:assertEquals(message.keys().sort(), ["deliveryMode", "payload"],
            "Only the fields that the record declares should be set");
}

type NoPropertiesMessage record {|
    *Message;
    never properties?;
    string payload;
|};

@test:Config {groups: ["client", "databinding"], dependsOn: [testClientBindClosedRecordWithoutOptionalFields]}
function testClientBindRecordExcludingPropertiesWithNever() returns error? {
    MessageProducer producer = check new (BROKER_URL, {...connectionConfig()});
    check producer->send({payload: "no-properties", properties: {"source": "test"}},
            {queueName: BINDING_CLIENT_RECORD_SHAPE_QUEUE});
    check producer->close();

    MessageConsumer consumer = check newBindingConsumer(BINDING_CLIENT_RECORD_SHAPE_QUEUE);
    NoPropertiesMessage|Error? result = consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    check consumer->close();
    NoPropertiesMessage? message = check result;
    if message is () {
        test:assertFail("Should receive a message");
    }
    test:assertEquals(message.payload, "no-properties");
    test:assertFalse(message.hasKey("properties"), "A field declared as never should not be set");
}

type RequiredPropertiesMessage record {|
    *Message;
    map<Property> properties;
    string payload;
|};

@test:Config {
    groups: ["client", "databinding"],
    dependsOn: [testClientBindRecordExcludingPropertiesWithNever]
}
function testClientBindRequiredPropertiesWithoutProperties() returns error? {
    check publishToQueue(BINDING_CLIENT_RECORD_SHAPE_QUEUE, "without-properties");

    MessageConsumer consumer = check newBindingConsumer(BINDING_CLIENT_RECORD_SHAPE_QUEUE);
    RequiredPropertiesMessage|Error? result = consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    check consumer->close();
    RequiredPropertiesMessage? message = check result;
    if message is () {
        test:assertFail("Should receive a message");
    }
    test:assertEquals(message.payload, "without-properties");
    test:assertEquals(message.properties, {});
}

type RequiredMessageIdMessage record {|
    *Message;
    string messageId;
    string payload;
|};

@test:Config {groups: ["client", "databinding", "negative"]}
function testClientBindMissingRequiredFieldClientAckRejects() returns error? {
    check publishToQueue(BINDING_CLIENT_REQUIRED_FIELD_QUEUE, "no-message-id");
    MessageConsumer consumer = check new (BROKER_URL, {
        messageVpn: MESSAGE_VPN,
        auth: {username: BROKER_USERNAME, password: BROKER_PASSWORD},
        subscriptionConfig: {queueName: BINDING_CLIENT_REQUIRED_FIELD_QUEUE, ackMode: CLIENT_ACK}
    });
    RequiredMessageIdMessage|Error? result = consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    check consumer->close();
    test:assertTrue(result is Error, "A message without a field that the type requires should fail data binding");
    if result is Error {
        test:assertEquals(result.message(), "Data binding failed: The message has no 'messageId', which the " +
                "requested message type does not declare as optional");
    }
    test:assertTrue(check queueIsEmpty(BINDING_CLIENT_REQUIRED_FIELD_QUEUE),
            "CLIENT_ACK consumer should reject a message that cannot be bound");
}

type RequiredIdDefaultTypeMessage record {|
    *Message;
    string messageId;
    string messageType = "fallback";
    string payload;
|};

@test:Config {
    groups: ["client", "databinding", "negative"],
    dependsOn: [testClientBindMissingRequiredFieldClientAckRejects]
}
function testClientBindMissingRequiredFieldWithDefaultedField() returns error? {
    check publishToQueue(BINDING_CLIENT_REQUIRED_FIELD_QUEUE, "no-message-id");
    MessageConsumer consumer = check new (BROKER_URL, {
        messageVpn: MESSAGE_VPN,
        auth: {username: BROKER_USERNAME, password: BROKER_PASSWORD},
        subscriptionConfig: {queueName: BINDING_CLIENT_REQUIRED_FIELD_QUEUE, ackMode: CLIENT_ACK}
    });
    RequiredIdDefaultTypeMessage|Error? result = consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    check consumer->close();
    test:assertTrue(result is Error, "A missing required field should fail data binding even when the type "
            + "has defaults");
    if result is Error {
        test:assertEquals(result.message(), "Data binding failed: The message has no 'messageId', which the " +
                "requested message type does not declare as optional");
    }
    test:assertTrue(check queueIsEmpty(BINDING_CLIENT_REQUIRED_FIELD_QUEUE),
            "CLIENT_ACK consumer should reject a message that cannot be bound");
}

type DefaultMessageTypeMessage record {|
    *Message;
    string messageType = "fallback";
    string payload;
|};

@test:Config {
    groups: ["client", "databinding", "negative"],
    dependsOn: [testClientBindRequiredPropertiesWithoutProperties]
}
function testClientBindMissingFieldWithDefaultFails() returns error? {
    check publishToQueue(BINDING_CLIENT_RECORD_SHAPE_QUEUE, "no-message-type");
    // CLIENT_ACK rejects the unbindable message, so it cannot leak into the next test on this shared queue.
    MessageConsumer consumer = check new (BROKER_URL, {
        messageVpn: MESSAGE_VPN,
        auth: {username: BROKER_USERNAME, password: BROKER_PASSWORD},
        subscriptionConfig: {queueName: BINDING_CLIENT_RECORD_SHAPE_QUEUE, ackMode: CLIENT_ACK}
    });
    DefaultMessageTypeMessage|Error? result = consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    check consumer->close();
    test:assertTrue(result is Error, "A field with a default value that the message lacks should fail data binding");
    if result is Error {
        test:assertEquals(result.message(), "Data binding failed: The message has no 'messageType', which the " +
                "requested message type does not declare as optional");
    }
    test:assertTrue(check queueIsEmpty(BINDING_CLIENT_RECORD_SHAPE_QUEUE),
            "CLIENT_ACK consumer should reject a message that cannot be bound");
}

@test:Config {groups: ["client", "databinding"], dependsOn: [testClientBindMissingFieldWithDefaultFails]}
function testClientReceiveDeliveryModes() returns error? {
    MessageProducer producer = check new (BROKER_URL, {...connectionConfig()});
    check producer->send({payload: "direct", messageId: "direct"}, {queueName: BINDING_CLIENT_RECORD_SHAPE_QUEUE});
    check producer->sendAwaitAcknowledgement({payload: "persistent", messageId: "persistent", deliveryMode: PERSISTENT},
            {queueName: BINDING_CLIENT_RECORD_SHAPE_QUEUE});
    check producer->sendAwaitAcknowledgement(
            {payload: "non-persistent", messageId: "non-persistent", deliveryMode: NON_PERSISTENT},
            {queueName: BINDING_CLIENT_RECORD_SHAPE_QUEUE});
    check producer->close();

    MessageConsumer consumer = check newBindingConsumer(BINDING_CLIENT_RECORD_SHAPE_QUEUE);
    map<DeliveryMode> modes = {};
    error? result = ();
    foreach int _ in 0 ..< 3 {
        Message|Error? message = consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
        if message is Error {
            result = message;
            break;
        }
        if message is () {
            result = error(string `Expected 3 messages, received ${modes.length()}`);
            break;
        }
        modes[message.messageId ?: ""] = message.deliveryMode;
    }
    check consumer->close();
    check result;
    // The broker delivers a message published DIRECT to a queue as a NON_PERSISTENT guaranteed message.
    test:assertEquals(modes, {"direct": NON_PERSISTENT, "persistent": PERSISTENT, "non-persistent": NON_PERSISTENT});
}

type PersistentOnlyMessage record {|
    *Message;
    PERSISTENT deliveryMode;
    string payload;
|};

@test:Config {
    groups: ["client", "databinding", "negative"],
    dependsOn: [testClientBindMissingRequiredFieldWithDefaultedField]
}
function testClientBindNarrowedFieldMismatchClientAckRejects() returns error? {
    check publishToQueue(BINDING_CLIENT_REQUIRED_FIELD_QUEUE, "direct");
    MessageConsumer consumer = check new (BROKER_URL, {
        messageVpn: MESSAGE_VPN,
        auth: {username: BROKER_USERNAME, password: BROKER_PASSWORD},
        subscriptionConfig: {queueName: BINDING_CLIENT_REQUIRED_FIELD_QUEUE, ackMode: CLIENT_ACK}
    });
    PersistentOnlyMessage|Error? result = consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    check consumer->close();
    test:assertTrue(result is Error, "A delivery mode outside the narrowed field type should fail data binding");
    if result is Error {
        test:assertEquals(result.message(), "Data binding failed: The message's 'deliveryMode' does not belong to " +
                "the type that the requested message type declares for it");
    }
    test:assertTrue(check queueIsEmpty(BINDING_CLIENT_REQUIRED_FIELD_QUEUE),
            "CLIENT_ACK consumer should reject a message that cannot be bound");
}

type PropertyMetadata record {|
    string origin;
    string kind = "fallback";
|};

type FixedPayloadMessage record {|
    *Message;
    map<PropertyMetadata> properties;
    byte[3] payload;
|};

@test:Config {groups: ["client", "databinding"], dependsOn: [testClientReceiveDeliveryModes]}
function testClientBindFixedLengthPayloadAndNestedProperties() returns error? {
    byte[] payload = [1, 2, 3];
    MessageProducer producer = check new (BROKER_URL, {...connectionConfig()});
    check producer->send({
        payload,
        properties: {
            "meta": {"origin": "test", "kind": "audit"},
            [HTTP_CONTENT_TYPE_PROP]: "application/octet-stream"
        }
    }, {queueName: BINDING_CLIENT_RECORD_SHAPE_QUEUE});
    check producer->close();

    MessageConsumer consumer = check newBindingConsumer(BINDING_CLIENT_RECORD_SHAPE_QUEUE);
    FixedPayloadMessage|Error? result = consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    check consumer->close();
    FixedPayloadMessage? message = check result;
    if message is () {
        test:assertFail("Should receive a message");
    }
    test:assertEquals(message.payload, [1, 2, 3]);
    // The HTTP content type surfaced from the message header is left out, as the narrowed type cannot hold it.
    test:assertEquals(message.properties, {"meta": {"origin": "test", "kind": "audit"}});
}

@test:Config {
    groups: ["client", "databinding", "negative"],
    dependsOn: [testClientBindNarrowedFieldMismatchClientAckRejects]
}
function testClientBindNestedPropertyMissingDefaultedFieldClientAckRejects() returns error? {
    byte[] payload = [1, 2, 3];
    MessageProducer producer = check new (BROKER_URL, {...connectionConfig()});
    check producer->send({payload, properties: {"meta": {"origin": "test"}}},
            {queueName: BINDING_CLIENT_REQUIRED_FIELD_QUEUE});
    check producer->close();
    MessageConsumer consumer = check new (BROKER_URL, {
        messageVpn: MESSAGE_VPN,
        auth: {username: BROKER_USERNAME, password: BROKER_PASSWORD},
        subscriptionConfig: {queueName: BINDING_CLIENT_REQUIRED_FIELD_QUEUE, ackMode: CLIENT_ACK}
    });
    FixedPayloadMessage|Error? result = consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    check consumer->close();
    test:assertTrue(result is Error, "A nested property without a defaulted field should fail data binding");
    if result is Error {
        test:assertEquals(result.message(), "Data binding failed: The message's 'properties' lacks a field with a " +
                "default value or an element of a fixed-length array that the requested message type declares, " +
                "which is not filled in");
    }
    test:assertTrue(check queueIsEmpty(BINDING_CLIENT_REQUIRED_FIELD_QUEUE),
            "CLIENT_ACK consumer should reject a message that cannot be bound");
}

@test:Config {
    groups: ["client", "databinding", "negative"],
    dependsOn: [testClientBindNestedPropertyMissingDefaultedFieldClientAckRejects]
}
function testClientBindFixedLengthPayloadMismatchClientAckRejects() returns error? {
    byte[] payload = [1, 2];
    MessageProducer producer = check new (BROKER_URL, {...connectionConfig()});
    check producer->send({payload, properties: {"meta": {"origin": "test", "kind": "audit"}}},
            {queueName: BINDING_CLIENT_REQUIRED_FIELD_QUEUE});
    check producer->close();
    MessageConsumer consumer = check new (BROKER_URL, {
        messageVpn: MESSAGE_VPN,
        auth: {username: BROKER_USERNAME, password: BROKER_PASSWORD},
        subscriptionConfig: {queueName: BINDING_CLIENT_REQUIRED_FIELD_QUEUE, ackMode: CLIENT_ACK}
    });
    FixedPayloadMessage|Error? result = consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    check consumer->close();
    test:assertTrue(result is Error, "A payload whose length differs from the fixed-length type should fail");
    if result is Error {
        test:assertEquals(result.message(), "Data binding failed: Cannot bind a payload of 2 bytes to type 'byte[3]'");
    }
    test:assertTrue(check queueIsEmpty(BINDING_CLIENT_REQUIRED_FIELD_QUEUE),
            "CLIENT_ACK consumer should reject a message that cannot be bound");
}

type UnionPropertiesMessage record {|
    *Message;
    map<PropertyMetadata|map<string>> properties;
    string payload;
|};

type RecordPropertiesMessage record {|
    *Message;
    record {|string origin;|} properties;
    readonly & byte[] payload;
|};

@test:Config {groups: ["client", "databinding"], dependsOn: [testClientBindFixedLengthPayloadAndNestedProperties]}
function testClientBindUnionAndRecordProperties() returns error? {
    byte[] bytes = [4, 5];
    MessageProducer producer = check new (BROKER_URL, {...connectionConfig()});
    check producer->send({payload: "union", properties: {"meta": {"origin": "test"}}},
            {queueName: BINDING_CLIENT_RECORD_SHAPE_QUEUE});
    check producer->send({payload: bytes, properties: {"origin": "test"}},
            {queueName: BINDING_CLIENT_RECORD_SHAPE_QUEUE});
    check producer->close();

    MessageConsumer consumer = check new (BROKER_URL, {
        messageVpn: MESSAGE_VPN,
        auth: {username: BROKER_USERNAME, password: BROKER_PASSWORD},
        subscriptionConfig: {queueName: BINDING_CLIENT_RECORD_SHAPE_QUEUE, ackMode: CLIENT_ACK}
    });
    UnionPropertiesMessage|Error? unionResult = consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    RecordPropertiesMessage|Error? recordResult = consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    if recordResult is RecordPropertiesMessage {
        check consumer->ack(recordResult);
    }
    check consumer->close();

    // The conversion picks `PropertyMetadata`, filling in its default, although the nested map fits `map<string>`.
    test:assertTrue(unionResult is Error, "A union member that needs a default should fail data binding");

    RecordPropertiesMessage? recordMessage = check recordResult;
    if recordMessage is () {
        test:assertFail("Should receive the message with record properties");
    }
    test:assertEquals(recordMessage.properties, {origin: "test"});
    test:assertEquals(recordMessage.payload, [4, 5]);
    test:assertTrue(recordMessage.payload.isReadOnly(), "A readonly payload type should give a readonly payload");
    test:assertTrue(check queueIsEmpty(BINDING_CLIENT_RECORD_SHAPE_QUEUE),
            "CLIENT_ACK consumer should reject a message that cannot be bound");
}

type FixedArrayRecord record {|
    int[3] values;
|};

type FixedArrayJsonMessage record {|
    *Message;
    FixedArrayRecord payload;
|};

@test:Config {
    groups: ["client", "databinding", "negative"],
    dependsOn: [testClientBindFixedLengthPayloadMismatchClientAckRejects]
}
function testClientBindShortNestedFixedArrayClientAckRejects() returns error? {
    check publishToQueue(BINDING_CLIENT_REQUIRED_FIELD_QUEUE, {values: [1, 2]}.toJsonString().toBytes());
    MessageConsumer consumer = check new (BROKER_URL, {
        messageVpn: MESSAGE_VPN,
        auth: {username: BROKER_USERNAME, password: BROKER_PASSWORD},
        subscriptionConfig: {queueName: BINDING_CLIENT_REQUIRED_FIELD_QUEUE, ackMode: CLIENT_ACK}
    });
    FixedArrayJsonMessage|Error? result = consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    check consumer->close();
    test:assertTrue(result is Error, "A JSON array shorter than the fixed-length type should fail data binding");
    if result is Error {
        test:assertEquals(result.message(), "Data binding failed: The payload has fewer elements than a " +
                "fixed-length array that the requested type declares for it");
    }
    test:assertTrue(check queueIsEmpty(BINDING_CLIENT_REQUIRED_FIELD_QUEUE),
            "CLIENT_ACK consumer should reject a message that cannot be bound");
}

type IntMapMessage record {|
    *Message;
    map<int> payload;
|};

@test:Config {
    groups: ["client", "databinding", "negative"],
    dependsOn: [testClientBindShortNestedFixedArrayClientAckRejects]
}
function testClientBindMapMessageToNarrowedMapClientAckRejects() returns error? {
    map<Value> payload = {"a": "not-an-int"};
    check publishToQueue(BINDING_CLIENT_REQUIRED_FIELD_QUEUE, payload);
    MessageConsumer consumer = check new (BROKER_URL, {
        messageVpn: MESSAGE_VPN,
        auth: {username: BROKER_USERNAME, password: BROKER_PASSWORD},
        subscriptionConfig: {queueName: BINDING_CLIENT_REQUIRED_FIELD_QUEUE, ackMode: CLIENT_ACK}
    });
    IntMapMessage|Error? result = consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    check consumer->close();
    test:assertTrue(result is Error, "A map entry outside the narrowed map type should fail data binding");
    if result is Error {
        test:assertTrue(result.message().startsWith("Data binding failed: "),
                "Error message should indicate a data binding failure");
    }
    test:assertTrue(check queueIsEmpty(BINDING_CLIENT_REQUIRED_FIELD_QUEUE),
            "CLIENT_ACK consumer should reject a message that cannot be bound");
}

type UnionScalarPropertiesMessage record {|
    *Message;
    map<int>|map<string> properties;
    string payload;
|};

type ReadOnlyMinimalStringMessage readonly & MinimalStringMessage;

type ReadOnlyMapPayloadMessage record {|
    *Message;
    readonly & map<Value> payload;
|};

@test:Config {groups: ["client", "databinding"], dependsOn: [testClientBindUnionAndRecordProperties]}
function testClientBindHeaderPropertiesAndReadOnlyTypes() returns error? {
    map<Value> mapPayload = {"a": 1};
    MessageProducer producer = check new (BROKER_URL, {...connectionConfig()});
    check producer->send({payload: "headers", properties: {"count": 5, [HTTP_CONTENT_TYPE_PROP]: "text/plain"}},
            {queueName: BINDING_CLIENT_RECORD_SHAPE_QUEUE});
    check producer->send({payload: mapPayload}, {queueName: BINDING_CLIENT_RECORD_SHAPE_QUEUE});
    check producer->send({payload: "readonly"}, {queueName: BINDING_CLIENT_RECORD_SHAPE_QUEUE});
    check producer->close();

    MessageConsumer consumer = check newBindingConsumer(BINDING_CLIENT_RECORD_SHAPE_QUEUE);
    UnionScalarPropertiesMessage|Error? headersResult = consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    ReadOnlyMapPayloadMessage|Error? mapResult = consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    ReadOnlyMinimalStringMessage|Error? readOnlyResult = consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    check consumer->close();

    UnionScalarPropertiesMessage? headersMessage = check headersResult;
    if headersMessage is () {
        test:assertFail("Should receive the message with header properties");
    }
    // The HTTP content type surfaced from the header fits neither member together with `count`, so it is left out.
    test:assertEquals(headersMessage.properties, {"count": 5});

    ReadOnlyMapPayloadMessage? mapMessage = check mapResult;
    if mapMessage is () {
        test:assertFail("Should receive the message with a read-only map payload");
    }
    test:assertEquals(mapMessage.payload, {"a": 1});
    test:assertTrue(mapMessage.payload.isReadOnly(), "A readonly payload type should give a readonly payload");

    ReadOnlyMinimalStringMessage? readOnlyMessage = check readOnlyResult;
    if readOnlyMessage is () {
        test:assertFail("Should receive the message with a read-only message type");
    }
    test:assertEquals(readOnlyMessage.payload, "readonly");
    test:assertTrue(readOnlyMessage.isReadOnly(), "A readonly message type should give a readonly message");
}

type FixedArrayInTupleRecord record {|
    [string, int[3]] pair;
|};

type FixedArrayInTupleMessage record {|
    *Message;
    FixedArrayInTupleRecord payload;
|};

@test:Config {
    groups: ["client", "databinding", "negative"],
    dependsOn: [testClientBindMapMessageToNarrowedMapClientAckRejects]
}
function testClientBindShortFixedArrayInTupleClientAckRejects() returns error? {
    check publishToQueue(BINDING_CLIENT_REQUIRED_FIELD_QUEUE, {pair: ["a", [1]]}.toJsonString().toBytes());
    MessageConsumer consumer = check new (BROKER_URL, {
        messageVpn: MESSAGE_VPN,
        auth: {username: BROKER_USERNAME, password: BROKER_PASSWORD},
        subscriptionConfig: {queueName: BINDING_CLIENT_REQUIRED_FIELD_QUEUE, ackMode: CLIENT_ACK}
    });
    FixedArrayInTupleMessage|Error? result = consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    check consumer->close();
    test:assertTrue(result is Error, "A short fixed-length array in a tuple should fail data binding");
    if result is Error {
        test:assertEquals(result.message(), "Data binding failed: The payload has fewer elements than a " +
                "fixed-length array that the requested type declares for it");
    }
    test:assertTrue(check queueIsEmpty(BINDING_CLIENT_REQUIRED_FIELD_QUEUE),
            "CLIENT_ACK consumer should reject a message that cannot be bound");
}
