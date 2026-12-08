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
 * Decodes the text of a {@code TextMessage} as strict UTF-8 plus JCSMP's {@code C0 80} NUL and 3-byte surrogate pairs.
 * JCSMP's {@code getText()} cannot read a raw NUL byte, decodes malformed UTF-8 wrongly and logs the raw bytes.
 */
final class SdtTextDecoder {

    private static final int SDT_STRING_TYPE = 7;

    private SdtTextDecoder() {
    }

    /**
     * Decodes an SDT string field: a tag byte holding the type and the size of the length field, a big-endian length
     * of the whole field and NUL-terminated text decoded with {@link #decodeUtf8}.
     *
     * @param attachment the binary attachment of the message; its position is not changed
     * @return the decoded text
     * @throws BallerinaSolaceDatabindingException if the attachment is not an SDT string of UTF-8 text
     */
    static String decode(ByteBuffer attachment) {
        ByteBuffer buffer = attachment.duplicate();
        int available = buffer.remaining();
        if (available == 0) {
            throw decodingError("the binary attachment is empty");
        }
        int tag = buffer.get() & 0xFF;
        if (tag >>> 2 != SDT_STRING_TYPE) {
            throw decodingError(String.format("the binary attachment is not a structured data string (tag 0x%02X)",
                    tag));
        }
        int lengthBytes = (tag & 0x03) + 1;
        int headerLength = 1 + lengthBytes;
        if (available < headerLength + 1) {
            throw decodingError("the structured data string is truncated");
        }
        long fieldLength = 0;
        for (int i = 0; i < lengthBytes; i++) {
            fieldLength = (fieldLength << 8) | (buffer.get() & 0xFF);
        }
        if (fieldLength > available) {
            throw decodingError(String.format("the structured data string declares %d bytes but the attachment "
                    + "holds %d", fieldLength, available));
        }
        if (fieldLength < headerLength + 1) {
            throw decodingError(String.format("the structured data string declares an invalid length (%d)",
                    fieldLength));
        }
        // Like JCSMP, ignore any bytes after the declared field.
        byte[] text = new byte[(int) fieldLength - headerLength - 1];
        buffer.get(text);
        if (buffer.get() != 0) {
            throw decodingError("the structured data string is not NUL-terminated");
        }
        return decodeUtf8(text);
    }

    /**
     * Decodes text as strict UTF-8, also accepting the {@code C0 80} form of U+0000 that JCSMP writes and the 3-byte
     * surrogate pairs that JCSMP's {@code getText()} accepts.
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
                    .decode(ByteBuffer.wrap(fromModifiedUtf8(text)))
                    .toString();
        } catch (CharacterCodingException e) {
            throw decodingError("the text is not valid UTF-8");
        }
    }

    // Neither C0 80 nor a 3-byte surrogate occurs in valid UTF-8, so rewriting them cannot change valid text.
    private static byte[] fromModifiedUtf8(byte[] text) {
        byte[] result = null;
        int length = 0;
        for (int i = 0; i < text.length; i++) {
            int consumed = isModifiedNulAt(text, i) ? 2 : isSurrogatePairAt(text, i) ? 6 : 0;
            if (consumed == 0) {
                if (result != null) {
                    result[length++] = text[i];
                }
                continue;
            }
            if (result == null) {
                result = Arrays.copyOf(text, text.length);
                length = i;
            }
            if (consumed == 2) {
                result[length++] = 0;
            } else {
                length = writeSupplementary(result, length, surrogateAt(text, i), surrogateAt(text, i + 3));
            }
            i += consumed - 1;
        }
        return result == null ? text : Arrays.copyOf(result, length);
    }

    private static boolean isModifiedNulAt(byte[] text, int i) {
        return text[i] == (byte) 0xC0 && i + 1 < text.length && text[i + 1] == (byte) 0x80;
    }

    private static boolean isSurrogatePairAt(byte[] text, int i) {
        return i + 5 < text.length && isSurrogateAt(text, i, 0xA0) && isSurrogateAt(text, i + 3, 0xB0);
    }

    private static boolean isSurrogateAt(byte[] text, int i, int secondByteHigh) {
        return text[i] == (byte) 0xED && (text[i + 1] & 0xF0) == secondByteHigh && (text[i + 2] & 0xC0) == 0x80;
    }

    private static int surrogateAt(byte[] text, int i) {
        return 0xD000 | ((text[i + 1] & 0x3F) << 6) | (text[i + 2] & 0x3F);
    }

    private static int writeSupplementary(byte[] result, int offset, int high, int low) {
        int codePoint = Character.toCodePoint((char) high, (char) low);
        result[offset] = (byte) (0xF0 | (codePoint >>> 18));
        result[offset + 1] = (byte) (0x80 | ((codePoint >>> 12) & 0x3F));
        result[offset + 2] = (byte) (0x80 | ((codePoint >>> 6) & 0x3F));
        result[offset + 3] = (byte) (0x80 | (codePoint & 0x3F));
        return offset + 4;
    }

    static BallerinaSolaceDatabindingException decodingError(String reason) {
        return new BallerinaSolaceDatabindingException("Data binding failed: Cannot decode the text of the " +
                "TextMessage: " + reason);
    }
}
