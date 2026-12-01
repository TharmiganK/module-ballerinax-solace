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

import io.ballerina.lib.solace.common.BallerinaSolaceDatabindingException;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.nio.ByteBuffer;
import java.util.HexFormat;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

public class SdtTextDecoderTest {

    // Attachments as delivered by the broker for text published over the REST messaging API.
    @DataProvider
    public Object[][] wellFormed() {
        return new Object[][]{
                {"1f0000000961006200", "a\u0000b"},
                {"1f00000008610000", "a\u0000"},
                {"1f0000000ac3a9007800", "é\u0000x"},
                {"1f000000117b2261223a22780079227d00", "{\"a\":\"x\u0000y\"}"},
                {"1f0000000600", ""},
                {"1c05616200", "ab"},
                {"1d000761006200", "a\u0000b"},
                // As written by JCSMP: U+0000 as C0 80, supplementary characters as 4-byte UTF-8.
                {"1c0661c08000", "a\u0000"},
                {"1c0761c0806200", "a\u0000b"},
                {"1c0b78f09f9880c0807900", "x\uD83D\uDE00\u0000y"},
        };
    }

    @Test(dataProvider = "wellFormed")
    public void testDecodesWellFormedString(String attachmentHex, String expected) {
        assertEquals(SdtTextDecoder.decode(buffer(attachmentHex)), expected);
    }

    @Test
    public void testDecodesStringWithTwoByteLength() {
        String text = "x".repeat(300) + "\u0000y";
        byte[] attachment = new byte[3 + text.length() + 1];
        attachment[0] = 0x1d;
        attachment[1] = (byte) (attachment.length >>> 8);
        attachment[2] = (byte) attachment.length;
        System.arraycopy(text.getBytes(), 0, attachment, 3, text.length());
        assertEquals(SdtTextDecoder.decode(ByteBuffer.wrap(attachment)), text);
    }

    @Test
    public void testLeavesBufferPositionUnchanged() {
        ByteBuffer attachment = buffer("1f0000000961006200");
        SdtTextDecoder.decode(attachment);
        assertEquals(attachment.position(), 0);
    }

    @DataProvider
    public Object[][] malformed() {
        return new Object[][]{
                {"1f00000009fffe7800", "the text is not valid UTF-8"},
                {"1f00000009ff007800", "the text is not valid UTF-8"},
                {"1c0561c000", "the text is not valid UTF-8"},
                {"1c0661c0c100", "the text is not valid UTF-8"},
                {"2c056162", "not a structured data string (tag 0x2C)"},
                {"1f0000000a61006200", "declares 10 bytes but the attachment holds 9"},
                {"1f0000000961006201", "not NUL-terminated"},
                {"1f0000", "truncated"},
                {"", "empty"},
        };
    }

    @Test(dataProvider = "malformed")
    public void testRejectsMalformedAttachment(String attachmentHex, String reason) {
        BallerinaSolaceDatabindingException error = expectThrows(BallerinaSolaceDatabindingException.class,
                () -> SdtTextDecoder.decode(buffer(attachmentHex)));
        assertTrue(error.getMessage().startsWith("Data binding failed: Cannot decode the text of the TextMessage: "),
                error.getMessage());
        assertTrue(error.getMessage().contains(reason), error.getMessage());
    }

    private static ByteBuffer buffer(String hex) {
        return ByteBuffer.wrap(HexFormat.of().parseHex(hex));
    }
}
