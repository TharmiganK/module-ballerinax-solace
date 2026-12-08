/*
 * Copyright (c) 2026, WSO2 LLC. (http://www.wso2.org).
 *
 * WSO2 LLC. licenses this file to you under the Apache License,
 * Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package io.ballerina.lib.solace.consumer;

import com.solacesystems.jcsmp.JCSMPFactory;
import com.solacesystems.jcsmp.TextMessage;
import io.ballerina.lib.solace.common.BallerinaSolaceDatabindingException;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.concurrent.atomic.AtomicInteger;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.expectThrows;

public class MessageConverterTest {

    // The text {"a":"x<NUL>y"} as the REST messaging API delivers it, in standard UTF-8.
    private static final String REST_TEXT_WITH_NUL = "1f000000117b2261223a22780079227d00";

    @Test
    public void testReadsNulTextFromOtherPublishersWithoutJcsmpGetText() {
        TextMessage message = withAttachment(REST_TEXT_WITH_NUL);
        assertNull(message.getText(), "JCSMP cannot decode this text, which is what makes the fallback necessary");

        AtomicInteger getTextCalls = new AtomicInteger();
        assertEquals(MessageConverter.readText(countingGetText(message, getTextCalls)), "{\"a\":\"x\u0000y\"}");
        // JCSMP's getText() logs the raw payload bytes when it fails, so it must not be called here.
        assertEquals(getTextCalls.get(), 0);
    }

    @Test
    public void testReadsTextWrittenByJcsmp() {
        for (String text : new String[]{"plain", "a\u0000b", "x😀\u0000y", "é€", ""}) {
            AtomicInteger getTextCalls = new AtomicInteger();
            assertEquals(MessageConverter.readText(countingGetText(withText(text), getTextCalls)), text);
            assertEquals(getTextCalls.get(), 0, text);
        }
    }

    // Byte sequences that are not valid UTF-8. JCSMP's getText() decodes the first three to the wrong characters
    // ("A", U+10000 and U+D800) and throws IllegalArgumentException for the truncated one.
    @DataProvider
    public Object[][] invalidUtf8() {
        return new Object[][]{{"c181"}, {"f4908080"}, {"eda080"}, {"c378"}, {"fffe78"}};
    }

    @Test(dataProvider = "invalidUtf8")
    public void testRejectsTextThatIsNotValidUtf8WithoutJcsmpGetText(String textHex) {
        AtomicInteger getTextCalls = new AtomicInteger();
        TextMessage message = countingGetText(withAttachment(sdtString(textHex)), getTextCalls);
        BallerinaSolaceDatabindingException error = expectThrows(BallerinaSolaceDatabindingException.class,
                () -> MessageConverter.readText(message));
        assertEquals(error.getMessage(),
                "Data binding failed: Cannot decode the text of the TextMessage: the text is not valid UTF-8");
        assertEquals(getTextCalls.get(), 0);
    }

    @Test
    public void testReadsTextFromXmlContentPart() {
        TextMessage message = newTextMessage();
        message.writeBytes("caf\u00e9 \u0000x".getBytes(StandardCharsets.UTF_8));
        assertNull(message.getText(), "JCSMP does not read text from the XML content part");
        assertEquals(MessageConverter.readText(message), "caf\u00e9 \u0000x");
    }

    @Test
    public void testRejectsXmlContentPartThatIsNotValidUtf8() {
        TextMessage message = newTextMessage();
        message.writeBytes(HexFormat.of().parseHex("fffe78"));
        expectThrows(BallerinaSolaceDatabindingException.class, () -> MessageConverter.readText(message));
    }

    @DataProvider
    public Object[][] modifiedUtf8Content() {
        return new Object[][]{{"61c08062", "a\u0000b"}, {"78eda0bdedb880", "x\uD83D\uDE00"}};
    }

    @Test(dataProvider = "modifiedUtf8Content")
    public void testReadsModifiedUtf8FromXmlContentPart(String contentHex, String expected) {
        TextMessage message = newTextMessage();
        message.writeBytes(HexFormat.of().parseHex(contentHex));
        assertEquals(MessageConverter.readText(message), expected);
    }

    @Test
    public void testRejectsUnpairedSurrogateInXmlContentPart() {
        TextMessage message = newTextMessage();
        message.writeBytes(HexFormat.of().parseHex("78eda0bd"));
        expectThrows(BallerinaSolaceDatabindingException.class, () -> MessageConverter.readText(message));
    }

    @DataProvider
    public Object[][] decodedLikeJcsmp() {
        return new Object[][]{
                {"1c05616200ffff", "ab"},
                {"1c0a78eda0bdedb88000", "x\uD83D\uDE00"},
        };
    }

    @Test(dataProvider = "decodedLikeJcsmp")
    public void testDecodesLikeJcsmpGetText(String attachmentHex, String expected) {
        TextMessage message = withAttachment(attachmentHex);
        assertEquals(message.getText(), expected);
        assertEquals(MessageConverter.readText(message), expected);
    }

    @DataProvider
    public Object[][] shortContentReads() {
        return new Object[][]{{-1}, {2}};
    }

    @Test(dataProvider = "shortContentReads")
    public void testRejectsXmlContentPartThatCannotBeFullyRead(int read) {
        TextMessage message = newTextMessage();
        message.writeBytes("abc".getBytes(StandardCharsets.UTF_8));
        TextMessage unreadable = (TextMessage) Proxy.newProxyInstance(TextMessage.class.getClassLoader(),
                new Class<?>[]{TextMessage.class}, (proxy, method, args) -> {
                    if (method.getName().equals("readContentBytes")) {
                        return read;
                    }
                    try {
                        return method.invoke(message, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
        BallerinaSolaceDatabindingException error = expectThrows(BallerinaSolaceDatabindingException.class,
                () -> MessageConverter.readText(unreadable));
        assertEquals(error.getMessage(),
                "Data binding failed: Cannot decode the text of the TextMessage: the XML content part cannot be read");
    }

    @Test
    public void testReadsMessageWithoutTextAsEmptyString() {
        assertEquals(MessageConverter.readText(newTextMessage()), "");
        assertEquals(MessageConverter.readText(withAttachment("")), "");
    }

    private static TextMessage newTextMessage() {
        return JCSMPFactory.onlyInstance().createMessage(TextMessage.class);
    }

    private static TextMessage withText(String text) {
        TextMessage message = newTextMessage();
        message.setText(text);
        return message;
    }

    private static TextMessage withAttachment(String hex) {
        TextMessage message = newTextMessage();
        message.writeAttachment(HexFormat.of().parseHex(hex));
        return message;
    }

    private static String sdtString(String textHex) {
        int length = 2 + textHex.length() / 2 + 1;
        return String.format("1c%02x%s00", length, textHex);
    }

    private static TextMessage countingGetText(TextMessage message, AtomicInteger getTextCalls) {
        return (TextMessage) Proxy.newProxyInstance(TextMessage.class.getClassLoader(),
                new Class<?>[]{TextMessage.class}, (proxy, method, args) -> {
                    if (method.getName().equals("getText")) {
                        getTextCalls.incrementAndGet();
                    }
                    try {
                        return method.invoke(message, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }
}
