package bgu.spl.net.impl.tftp;

import bgu.spl.net.api.MessageEncoderDecoder;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

enum TftpOpcode {
    RRQ(1),
    WRQ(2),
    DATA(3),
    ACK(4),
    ERROR(5),
    DIRQ(6),
    LOGRQ(7),
    DELRQ(8),
    BCAST(9),
    DISC(10);

    private final int value;

    TftpOpcode(int value) {
        this.value = value;
    }

    public byte[] getOpcodeBytes() {
        return new byte[]{0, (byte) value};
    }
}

public class TftpClientEncDec implements MessageEncoderDecoder<byte[]> {
    private static final int OPCODE_LENGTH = 2;
    private byte[] buffer = new byte[1 << 10];
    private int len = 0;

        @Override
        public byte[] decodeNextByte(byte nextByte) {
            pushByte(nextByte);
            if (len >= OPCODE_LENGTH) {
                short opcode = bytesToShort(Arrays.copyOfRange(buffer, 0, OPCODE_LENGTH));
               if (checkIfFinished(opcode, nextByte)) {
                    byte[] packet = Arrays.copyOf(buffer, len);
                    reset();
                    return packet;
                }
            }
            return null;
        }

    @Override
    public byte[] encode(byte[] message) {
        String fullCommand = new String(message, StandardCharsets.UTF_8).trim();
        String[] parts = fullCommand.split(" ", 2); // Split into command and the rest
        String command = parts[0];
        byte[] commandData = (parts.length > 1 ? parts[1] : "").getBytes(StandardCharsets.UTF_8);
    
        TftpOpcode opcode = TftpOpcode.valueOf(command.toUpperCase()); // Convert command to enum value
        byte[] opcodeBytes = opcode.getOpcodeBytes(); // Get opcode bytes from the enum
    
        byte[] encodedMessage; // Declare the array to hold the complete message to send
    
        switch (opcode) {
            case RRQ:
            case WRQ:
            case LOGRQ:
            case DELRQ:
                // Prepare the byte array to include the opcode, the filename/data, and a null terminator
                encodedMessage = new byte[opcodeBytes.length + commandData.length + 1];
                System.arraycopy(opcodeBytes, 0, encodedMessage, 0, opcodeBytes.length);
                System.arraycopy(commandData, 0, encodedMessage, opcodeBytes.length, commandData.length);
                encodedMessage[encodedMessage.length - 1] = 0; // Null terminator
                break;
    
            case DATA:
                // For DATA, assume commandData includes packet size and block number
                encodedMessage = new byte[opcodeBytes.length + commandData.length];
                System.arraycopy(opcodeBytes, 0, encodedMessage, 0, opcodeBytes.length);
                System.arraycopy(commandData, 0, encodedMessage, opcodeBytes.length, commandData.length);
                break;
    
            case ACK:
            case ERROR:
                // // For ACK and ERROR, assume commandData includes necessary additional data (like block number or error code)
                // encodedMessage = new byte[opcodeBytes.length + commandData.length];
                // System.arraycopy(opcodeBytes, 0, encodedMessage, 0, opcodeBytes.length);
                // System.arraycopy(commandData, 0, encodedMessage, opcodeBytes.length, commandData.length);

                encodedMessage = new byte[4];  // Create a new byte array of correct size
                System.arraycopy(message, 0, encodedMessage, 0, 4);  // Copy the full message as it contains all needed data
                break;

            case DIRQ:
            case DISC:
                // These commands consist only of the opcode
                encodedMessage = opcodeBytes;
                break;
    
            default:
                return null; // Unknown command
        }
    
        return encodedMessage;
    }
    

    private void pushByte(byte nextByte) {
        if (len >= buffer.length) {
            buffer = Arrays.copyOf(buffer, len * 2);
        }
        buffer[len++] = nextByte;
    }

    private boolean checkIfFinished(short opcode, byte nextByte) {
        switch (opcode) {
            case 1:
            case 2:
            case 7:
            case 8:
                // Opcode + filename + 0
                return nextByte == 0;
            case 9:
                return nextByte == 0 && len >= 5;
            case 3:
                // Opcode + packet size + block number + data
                if (len >= 6) {
                    int packetSize = bytesToShort(Arrays.copyOfRange(buffer, 2, 4));
                    return len == 6 + packetSize && packetSize <= 512; // Check total packet size
                }
                return false; // Not enough bytes for packet size
            case 4:
                // Opcode + block number
                return len == 4;
            case 5:
                return len>=4 && nextByte == 0;
            case 6:
            case 10:
                // Opcode only
                return len == OPCODE_LENGTH;
            default:
                throw new IllegalArgumentException("Invalid TFTP opcode"); // Unsupported opcode
        }
    }

    private short bytesToShort(byte[] byteArr) {
        return (short) ((byteArr[0] & 0xff) << 8 | (byteArr[1] & 0xff));
    }

    private void reset() {
        buffer = new byte[1 << 10];
        len = 0;
    }

    private void handleError(String msg) {
        System.out.println("ERROR: " + msg);
    }
}