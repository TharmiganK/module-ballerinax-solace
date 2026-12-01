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

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/**
 * Decodes the text of a {@code TextMessage} as strict UTF-8, also accepting the {@code C0 80} form of U+0000 that JCSMP
 * writes. JCSMP's own {@code getText()} is not used: it returns {@code null} for text that other publishers, such as
 * the REST messaging API, write with a NUL byte, logs the raw bytes when it fails, throws on truncated sequences, and
 * decodes overlong and out-of-range sequences to the wrong characters.
 */
final class SdtTextDecoder {

    private static final int SDT_STRING_TYPE = 7;

    private SdtTextDecoder() {
    }

    /**
     * Decodes an SDT string: a tag byte (type 7 in the upper six bits, the size of the length field minus one in the
     * lower two), a big-endian length covering the whole field, the UTF-8 text and a terminating NUL byte. The text
     * may also hold U+0000 in the {@code C0 80} form that JCSMP writes.
     *
     * @param attachment the binary attachment of the message; its position is not changed
     * @return the decoded text
     * @throws BallerinaSolaceDatabindingException if the attachment is not a well-formed SDT string of UTF-8 text
     */
    static String decode(ByteBuffer attachment) {
        ByteBuffer buffer = attachment.duplicate();
        int fieldLength = buffer.remaining();
        if (fieldLength == 0) {
            throw decodingError("the binary attachment is empty");
        }
        int tag = buffer.get() & 0xFF;
        if (tag >>> 2 != SDT_STRING_TYPE) {
            throw decodingError(String.format("the binary attachment is not a structured data string (tag 0x%02X)",
                    tag));
        }
        int lengthBytes = (tag & 0x03) + 1;
        int headerLength = 1 + lengthBytes;
        if (fieldLength < headerLength + 1) {
            throw decodingError("the structured data string is truncated");
        }
        long declaredLength = 0;
        for (int i = 0; i < lengthBytes; i++) {
            declaredLength = (declaredLength << 8) | (buffer.get() & 0xFF);
        }
        if (declaredLength != fieldLength) {
            throw decodingError(String.format("the structured data string declares %d bytes but the attachment "
                    + "holds %d", declaredLength, fieldLength));
        }
        byte[] text = new byte[fieldLength - headerLength - 1];
        buffer.get(text);
        if (buffer.get() != 0) {
            throw decodingError("the structured data string is not NUL-terminated");
        }
        return decodeUtf8(text);
    }

    /**
     * Decodes text as strict UTF-8, accepting the {@code C0 80} form of U+0000.
     *
     * @param text the encoded text
     * @return the decoded text
     * @throws BallerinaSolaceDatabindingException if the text is not valid UTF-8
     */
    static String decodeUtf8(byte[] text) {
        try {
            return StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(withStandardNul(text)))
                    .toString();
        } catch (CharacterCodingException e) {
            throw decodingError("the text is not valid UTF-8");
        }
    }

    // 0xC0 never occurs in well-formed UTF-8, so C0 80 can only be JCSMP's encoding of U+0000.
    private static byte[] withStandardNul(byte[] text) {
        int first = indexOfModifiedNul(text);
        if (first < 0) {
            return text;
        }
        byte[] result = new byte[text.length - 1];
        System.arraycopy(text, 0, result, 0, first);
        int length = first;
        for (int i = first; i < text.length; i++) {
            if (isModifiedNulAt(text, i)) {
                result[length++] = 0;
                i++;
            } else {
                result[length++] = text[i];
            }
        }
        return length == result.length ? result : Arrays.copyOf(result, length);
    }

    private static int indexOfModifiedNul(byte[] text) {
        for (int i = 0; i < text.length; i++) {
            if (isModifiedNulAt(text, i)) {
                return i;
            }
        }
        return -1;
    }

    private static boolean isModifiedNulAt(byte[] text, int i) {
        return text[i] == (byte) 0xC0 && i + 1 < text.length && text[i + 1] == (byte) 0x80;
    }

    static BallerinaSolaceDatabindingException decodingError(String reason) {
        return new BallerinaSolaceDatabindingException("Data binding failed: Cannot decode the text of the " +
                "TextMessage: " + reason);
    }
}
