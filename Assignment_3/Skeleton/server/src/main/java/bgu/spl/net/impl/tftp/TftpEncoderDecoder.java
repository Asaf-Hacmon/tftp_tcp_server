package bgu.spl.net.impl.tftp;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import bgu.spl.net.api.MessageEncoderDecoder;

public class TftpEncoderDecoder implements MessageEncoderDecoder<byte[]> {
    private static final int OPCODE_LENGTH = 2;

    private byte[] bytes = new byte[1 << 10]; // Start with 1k buffer
    private int len = 0;

    @Override
    public byte[] decodeNextByte(byte nextByte) {
        pushByte(nextByte);

        if (len >= OPCODE_LENGTH) {
            short opcode = bytesToShort(Arrays.copyOfRange(bytes, 0, OPCODE_LENGTH));
            //int messageLength = getMessageLength(opcode);
            boolean finished = checkIfFinished(opcode, nextByte);
            //System.out.println(messageLength + "this is the message len");

            if (finished) {
                byte[] message = Arrays.copyOf(bytes, len);
                reset();
                return message;
            }
        }

        return null; // Message not fully received yet
    }

    @Override
    public byte[] encode(byte[] message) {
        short opcode = bytesToShort(Arrays.copyOfRange(message, 0, OPCODE_LENGTH));

        switch (opcode) {
            case 1:
                return encodeRRQ(message);
            case 2:
                return encodeWRQ(message);
            case 3:
                return encodeDATA(message);
            case 4:
                return encodeACK(message);
            case 5:
                return encodeErr(message);
            case 6:
                return encodeDIRQ();
            case 7:
                return encodeLOGRQ(message);
            case 8:
                return encodeDELRQ(message);
            case 9:
                return encodeBcast(message);
            case 10:
                return encodeDISC();
            default:
                return null; // Unsupported opcode
        }
    }

    private byte[] encodeErr(byte[] message){
        return Arrays.copyOf(message, message.length);
    }
    private byte[] encodeRRQ(byte[] message) {
        // Assuming message format: [opcode (2 bytes), filename (UTF-8 encoded), 0]
        return Arrays.copyOf(message, message.length);
    }

    private byte[] encodeWRQ(byte[] message) {
        // Assuming message format: [opcode (2 bytes), filename (UTF-8 encoded), 0]
        return Arrays.copyOf(message, message.length);
    }

    private byte[] encodeBcast(byte[] message) {
        // Assuming message format: [opcode (2 bytes), filename (UTF-8 encoded), 0]
        return Arrays.copyOf(message, message.length);
    }

    private byte[] encodeDATA(byte[] message) {
        // Assuming message format: [opcode (2 bytes), packet size (2 bytes), block number (2 bytes), data]
        return Arrays.copyOf(message, message.length);
    }

    private byte[] encodeACK(byte[] message) {
        // Assuming message format: [opcode (2 bytes), block number (2 bytes)]
        return Arrays.copyOf(message, message.length);
    }

    private byte[] encodeDIRQ() {
        // Assuming message format: [opcode (2 bytes)]
        return new byte[] { 0, 6 };
    }

    private byte[] encodeLOGRQ(byte[] message) {
        // Assuming message format: [opcode (2 bytes), username (UTF-8 encoded), 0]
        return Arrays.copyOf(message, message.length);
    }

    private byte[] encodeDELRQ(byte[] message) {
        // Assuming message format: [opcode (2 bytes), filename (UTF-8 encoded), 0]
        return Arrays.copyOf(message, message.length);
    }

    private byte[] encodeDISC() {
        // Assuming message format: [opcode (2 bytes)]
        return new byte[] { 0, 10 };
    }

    private boolean checkIfFinished(short opcode, byte nextByte){
        switch (opcode) {
            case 1:
            case 2:
            case 7:
            case 8:
                // Opcode + filename + 0
                return nextByte == 0;
            case 3:
                // // Opcode + packet size + block number + data
                //     return nextByte == 0 && len < 512;
                // Opcode + packet size + block number + data
                if (len >= 6) {
                    int packetSize = bytesToShort(Arrays.copyOfRange(bytes, 2, 4));
                    return len == 6 + packetSize && packetSize <= 512; // Check total packet size
                }
                return false; // Not enough bytes for packet size
            case 4:
                // Opcode + block number
                return len == 4;
            case 6:
            case 10:
                // Opcode only
                return len == OPCODE_LENGTH;
            default:
                throw new IllegalArgumentException("Invalid TFTP opcode"); // Unsupported opcode
        }
    }    

    private void pushByte(byte nextByte) {
        if (len >= bytes.length) {
            bytes = Arrays.copyOf(bytes, len * 2);
        }
        bytes[len++] = nextByte;
    }

    private short bytesToShort(byte[] bytes) {
        return (short) ((bytes[0] << 8) | (bytes[1] & 0xFF));
    }

    private void reset() {
        bytes = new byte[1 << 10];
        len = 0;
    }
}
