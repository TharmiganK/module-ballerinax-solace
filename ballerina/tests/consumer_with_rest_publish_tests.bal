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

import ballerina/http;
import ballerina/lang.runtime;
import ballerina/test;

final http:Client solaceRest = check new (BROKER_REST_EP_URL);

@test:Config {
    groups: ["consumer", "REST"]
}
isolated function testReceiveJsonPayloads() returns error? {
    MessageConsumer consumer = check createQueueConsumer("jsonQueue");
    json payload = {
        "message": "This is a sample message"
    };

    http:Response _ = check solaceRest->/QUEUE/jsonQueue.post(payload, mediaType = "application/json; charset=utf-8");
    StringPayloadMessage? msg = check consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    test:assertTrue(msg is StringPayloadMessage, "Should receive a message");
    if msg is () {
        check consumer->close();
        return;
    }

    json receivedPayload = check msg.payload.fromJsonString();
    test:assertEquals(receivedPayload, payload, "Received payload is different");
    check consumer->close();
}

@test:Config {
    groups: ["consumer", "REST"]
}
isolated function testReceiveTextPayloads() returns error? {
    MessageConsumer consumer = check createQueueConsumer("textQueue");
    string payload = "Hello, Solace!";

    http:Response _ = check solaceRest->/QUEUE/textQueue.post(payload, mediaType = "text/plain; charset=utf-8");
    // The REST gateway delivers a text/plain body as a native TextMessage, so requesting a byte[]
    // payload here would now be rejected - bind directly to `string` instead.
    StringPayloadMessage? msg = check consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    test:assertTrue(msg is StringPayloadMessage, "Should receive a message");
    if msg is () {
        check consumer->close();
        return;
    }

    test:assertEquals(msg.payload, payload, "Received payload is different");
    check consumer->close();
}

@test:Config {
    groups: ["consumer", "REST"]
}
isolated function testReceiveXmlPayloads() returns error? {
    MessageConsumer consumer = check createQueueConsumer("xmlQueue");
    xml payload = xml `<message><content>Hello, Solace!</content></message>`;

    http:Response _ = check solaceRest->/QUEUE/xmlQueue.post(payload, mediaType = "application/xml; charset=utf-8");
    // The REST gateway delivers application/xml content as a native TextMessage carrying the raw
    // XML text (it does not set this module's XML marker property, which only our own producer
    // sets), so bind to `string` here and parse the XML manually, rather than binding to `xml`.
    StringPayloadMessage? msg = check consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    test:assertTrue(msg is StringPayloadMessage, "Should receive a message");
    if msg is () {
        check consumer->close();
        return;
    }

    xml receivedPayload = check xml:fromString(msg.payload);
    test:assertEquals(receivedPayload, payload, "Received payload is different");
    check consumer->close();
}

@test:Config {
    groups: ["consumer", "REST"]
}
isolated function testReceiveBinaryPayload() returns error? {
    MessageConsumer consumer = check createQueueConsumer("binaryQueue");
    byte[] payload = "Hello".toBytes();

    http:Response _ = check solaceRest->/QUEUE/binaryQueue.post(payload, mediaType = "application/octet-stream");
    Message? msg = check consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    test:assertTrue(msg is Message, "Should receive a message");
    if msg is () {
        check consumer->close();
        return;
    }

    test:assertEquals(msg.payload, payload, "Received payload is different");
    check consumer->close();
}

@test:Config {
    groups: ["consumer", "REST", "negative"]
}
isolated function testReceiveInvalidJsonPayload() returns error? {
    MessageConsumer consumer = check createQueueConsumer("invalidJsonQueue");
    string payload = "This is not valid JSON";

    http:Response _ = check solaceRest->/QUEUE/invalidJsonQueue.post(payload, mediaType = "application/json; charset=utf-8");
    StringPayloadMessage? msg = check consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    test:assertTrue(msg is StringPayloadMessage, "Should receive a message");
    if msg is () {
        check consumer->close();
        return;
    }

    json|error receivedPayload = msg.payload.fromJsonString();
    test:assertTrue(receivedPayload is error, "Should fail to parse invalid JSON payload");
    check consumer->close();
}

@test:Config {
    groups: ["consumer", "REST", "negative"]
}
isolated function testReceiveTimeoutWhenNothingPublished() returns error? {
    MessageConsumer consumer = check createQueueConsumer("emptyRestQueue");

    Message? msg = check consumer->receive(SHORT_RECEIVE_TIMEOUT);
    test:assertTrue(msg is (), "Should return null when no message is published");
    check consumer->close();
}

// The REST gateway writes text as standard UTF-8, where U+0000 is a raw NUL byte. JCSMP writes and reads it as
// modified UTF-8 (`C0 80`), so its `getText()` returns null for such a message.
const string TEXT_WITH_NUL = "{\"id\":\"X\",\"note\":\"a\u{0}b\"}";

final BindingRecorder textDecodingListenerRecorder = new;

Service textDecodingListenerService = @ServiceConfig {
    queueName: "textDecodingQueue",
    ackMode: AUTO_ACK
} service object {
    remote function onMessage(record {|*Message; string payload;|} message) returns error? {
        textDecodingListenerRecorder.addPayload(message.payload);
    }
};

// One test covers text decoding for the Listener and the MessageConsumer on one queue, since the test broker allows
// only 100 endpoints and a message left by one test would reach the next.
@test:Config {
    groups: ["consumer", "listener", "REST", "negative"]
}
function testReceiveTextPayloadDecoding() returns error? {
    byte[] invalidUtf8 = [0xFF, 0x00, 0x78];
    http:Response _ = check solaceRest->/QUEUE/textDecodingQueue.post(invalidUtf8, mediaType = "text/plain");
    MessageConsumer clientAckConsumer = check new (BROKER_URL, {
        messageVpn: MESSAGE_VPN,
        auth: {username: BROKER_USERNAME, password: BROKER_PASSWORD},
        subscriptionConfig: {queueName: "textDecodingQueue", ackMode: CLIENT_ACK}
    });
    Message|Error? invalid = clientAckConsumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    check clientAckConsumer->close();
    test:assertTrue(invalid is Error, "Text that is not valid UTF-8 should fail data binding");
    if invalid is Error {
        test:assertEquals(invalid.message(), "Data binding failed: Cannot decode the text of the TextMessage: " +
                "the text is not valid UTF-8");
    }
    test:assertTrue(queueIsEmpty("textDecodingQueue") is true,
            "CLIENT_ACK consumer should reject a message whose text cannot be decoded");

    Listener solaceListener = check new (BROKER_URL, {...connectionConfig()});
    check solaceListener.attach(textDecodingListenerService);
    check solaceListener.'start();
    http:Response|error published = solaceRest->/QUEUE/textDecodingQueue.post(TEXT_WITH_NUL,
        mediaType = "text/plain; charset=utf-8");
    if published is http:Response {
        waitForBindingPayload(textDecodingListenerRecorder);
        // Give the auto-acknowledgement a moment to reach the broker.
        runtime:sleep(2);
    }
    check solaceListener.gracefulStop();
    http:Response _ = check published;
    test:assertEquals(textDecodingListenerRecorder.payloadCount(), 1,
            "The listener should receive exactly one message");
    test:assertEquals(textDecodingListenerRecorder.lastPayload(), TEXT_WITH_NUL,
            "Text with a NUL byte should reach the listener intact");
    test:assertTrue(check queueIsEmpty("textDecodingQueue"), "The listener should acknowledge its message");

    foreach int _ in 0 ..< 2 {
        http:Response _ = check solaceRest->/QUEUE/textDecodingQueue.post(TEXT_WITH_NUL,
            mediaType = "text/plain; charset=utf-8");
    }
    MessageConsumer consumer = check createQueueConsumer("textDecodingQueue");
    Message|Error? asAnydata = consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    StringPayloadMessage|Error? asString = consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
    runtime:sleep(2);
    check consumer->close();
    Message? anydataMessage = check asAnydata;
    StringPayloadMessage? stringMessage = check asString;
    if anydataMessage is () || stringMessage is () {
        test:assertFail("The consumer should receive both messages");
    }
    test:assertEquals(anydataMessage.payload, TEXT_WITH_NUL, "Text with a NUL byte should bind to anydata intact");
    test:assertEquals(stringMessage.payload, TEXT_WITH_NUL, "Text with a NUL byte should bind to string intact");
    test:assertTrue(check queueIsEmpty("textDecodingQueue"), "Every message should be acknowledged");
}

isolated function createQueueConsumer(string queueName) returns MessageConsumer|error {
    return new (BROKER_URL, {
        messageVpn: MESSAGE_VPN,
        auth: {
            username: BROKER_USERNAME,
            password: BROKER_PASSWORD
        },
        subscriptionConfig: {queueName}
    });
}
