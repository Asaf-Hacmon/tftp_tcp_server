package bgu.spl.net.impl.tftp;

import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import bgu.spl.net.api.MessagingProtocol;

public class TftpClientProtocol implements MessagingProtocol<byte[]> {
    private boolean shouldTerminate = false;
    private FileOutputStream fileOutStream = null;
    private String fileToSend;
    private int expectedBlockNumber = 1;
    private TftpClient client;
    private TftpClientEncDec encdec;
    private OutputStream out;


    private Map<Integer, byte[]> blockDataMap;
    private int lastSentBlockNumber = 0;
    private int lastAcknowledgedBlockNumber = 0;


    @Override
    public byte[] process(byte[] msg) {
        short opcode = (short) ((msg[0] & 0xff) << 8 | (msg[1] & 0xff));
        //short blockNumber = (short) ((msg[2] << 8) | (msg[3] & 0xff));
        switch (opcode) {
            case 3: // DATA
                handleData(msg);
                break;
            case 4: // ACK
                try {
                    handleAckPacket(msg);
                } catch (IOException e) {
                    // TODO Auto-generated catch block
                    e.printStackTrace();
                }
                break;
            case 5: // ERROR
                handleError(msg);
                break;
            case 9: // BCAST
                handleBcast(msg);
                break;
            default:
                System.out.println("Received unknown packet type");
        }
        return null;
    }

    @Override
    public boolean shouldTerminate() {
        return shouldTerminate;
    }

    /**
     * @param msg
     */
    private void handleData(byte[] msg) {
        NamedOutputStream stream = client.getNamedOutputStream();
        if (stream == null && !client.getDIRQFlag()) {
             System.out.println("No active file stream.");
             return;
         }

        try {
            short blockNumber = (short) ((msg[4] << 8) | (msg[5] & 0xff));
            int dataLength = msg.length - 6;
            if(client.getDIRQFlag()){
                sendAck(1);
                client.setDIRQFlag(false);
                handleDIRQ(msg);
            }
            else if (blockNumber == expectedBlockNumber) {
                stream.writeData(msg, 6, dataLength);
                expectedBlockNumber++;
                sendAck(blockNumber);

                if (dataLength < 512) {  // Check if it is the last packet
                    client.setfileToSend(null);
                    System.out.println("File transfer complete.");
                    client.resetNamedOutputStream();  // Reset after transfer is complete
                    expectedBlockNumber = 1;
        }
                
            } else {
                System.out.println("Received out-of-order packet.");
                sendAck(expectedBlockNumber - 1);  // Resend ACK for the last correct block
            }       
        } catch (IOException e) {
            System.out.println("Failed to write to file: " + e.getMessage());
            client.resetNamedOutputStream();  // Reset on error
        }
    }

    private void sendAck(int blockNumber) {
        byte[] ackPacket = new byte[]{0, 4, (byte) ((blockNumber >> 8) & 0xFF), (byte) (blockNumber & 0xFF)};
        try {
            if (client != null) {
                client.sendAck(ackPacket);
            }
        } catch (IOException e) {
            System.out.println("Failed to send ACK: " + e.getMessage());
        }
    }

    private void handleError(byte[] msg) {
        short errorNum = (short) ((msg[2] << 8) | (msg[3] & 0xff));
        if(errorNum == 5)
            client.setfileToSend(null);
        String errorMessage = new String(msg, 4, msg.length - 4, StandardCharsets.UTF_8);
        System.out.println("ERROR: " + errorMessage);
        if(client.getNamedOutputStream() != null){
            client.getNamedOutputStream().delete();  // Delete the file
            client.resetNamedOutputStream();  // Reset on error
        }
    }

    private void handleBcast(byte[] msg) {
        String info = new String(msg, 3, msg.length - 3, StandardCharsets.UTF_8);
        byte addedOrDel = msg[2];
        if(addedOrDel == (byte) 1)
            System.out.println("BCAST: " + "added " + info);
        else
            System.out.println("BCAST: " + "deleted " + info);
    }

    public void setClient(TftpClient client) {
        this.client = client;
    }

    private void handleWRQ(String fileName){
        this.encdec = client.getEncDec();
        this.out = client.getOut();
        try {
            // Read file data from the server's Files folder
            byte[] fileData = readFileFromClient(fileName);
            
            // Send file data to the client using DATA packets
            sendFileDataToServer(fileData);
        } catch (NoSuchFileException e) {
            System.out.println("File not found: " + fileName);
        } catch (IOException e) {
            System.out.println("Failed to read file: " + e.getMessage());
        } catch (Exception e) {
            System.out.println("Unhandled exception: " + e.getMessage());
        }
    }

    private byte[] readFileFromClient(String fileName) throws IOException {
        Path filePath = Paths.get(fileName);
        if (!Files.exists(filePath)) {
            throw new NoSuchFileException(filePath.toString());
        }
        return Files.readAllBytes(filePath);
    }

    private void sendFileDataToServer(byte[] fileData) throws IOException {
        List<byte[]> dataPackets = splitIntoPackets(fileData, 3); // Opcode 3 for DATA packet
        blockDataMap = new ConcurrentHashMap<>();
    
        // Map block numbers to their corresponding data packets
        int blockNumber = 1;
        for (byte[] packet : dataPackets) {
            blockDataMap.put(blockNumber++, packet);
        }
    
        // Initiate sending the first packet
        sendNextPacket();
    }

    private List<byte[]> splitIntoPackets(byte[] data, int opcode) {
        List<byte[]> packets = new ArrayList<>();
        int offset = 0;
        final int MAX_PACKET_DATA_SIZE = 512; // Maximum data size per packet

        // Initialize block number to 1
        int blockNumber = 1;

        while (offset < data.length) {
            int length = Math.min(MAX_PACKET_DATA_SIZE , data.length - offset);
            byte[] packetData = new byte[6 + length]; // Opcode (2 bytes) + Block Number (2 bytes) + Data

            //Set opcode
            packetData[0] = 0;
            packetData[1] = (byte) opcode; // Opcode for the specified packet type

            // Set packet size
            packetData[2] = (byte) ((length >> 8) & 0xFF); // Packet Size High Byte
            packetData[3] = (byte) (length & 0xFF); // Packet Size Low Byte

            // Set block number
            packetData[4] = (byte) ((blockNumber >> 8) & 0xFF); // Block Number High Byte
            packetData[5] = (byte) (blockNumber & 0xFF); // Block Number Low Byte
            
            // copy data and increment block number
            System.arraycopy(data, offset, packetData, 6, length);
            packets.add(packetData);
            blockNumber++;

            offset += length;
        }
        
        return packets;
    }

    private void sendNextPacket() throws IOException {
        if (blockDataMap.containsKey(lastAcknowledgedBlockNumber + 1)) {
            byte[] packetToSend = blockDataMap.get(lastAcknowledgedBlockNumber + 1);
            //byte[] encoded = encdec.encode(packetToSend);
            out.write(packetToSend);
            out.flush();
            lastSentBlockNumber = lastAcknowledgedBlockNumber + 1;
        }
        else{
            blockDataMap.clear();
            lastSentBlockNumber = 0;
            lastAcknowledgedBlockNumber = 0;
        }
    }

    private void handleAckPacket(byte[] message) throws IOException {
        // Extract block number from the message
        short blockNumber = (short) ((message[2] << 8) | (message[3] & 0xff));
        System.out.println("Received ACK packet for block number: " + blockNumber); // Print the received ACK packet's block number
        if(client.getFileToSend() != null){
            if(blockNumber == 0)
                handleWRQ(client.getFileToSend());
            else if (blockNumber == lastSentBlockNumber) {
                lastAcknowledgedBlockNumber = blockNumber;
                sendNextPacket();
            }
            else {
                // Handle out-of-order ACK or resend last packet if necessary
                System.out.println("Received out-of-order ACK for block number: " + blockNumber);
                if (blockDataMap.containsKey(lastAcknowledgedBlockNumber + 1)) {
                    out.write(blockDataMap.get(lastAcknowledgedBlockNumber + 1));
                }
            }
        }

    }
    

    private void handleDIRQ(byte[] msg){
        // Extract file names starting from byte 6
        String fileNames = new String(msg, 6, msg.length - 6, StandardCharsets.UTF_8);
        
        // Split the file names
        String[] files = fileNames.split("\0");
        
        // Remove the last element which is empty
        List<String> fileList = new ArrayList<>(Arrays.asList(files));
        //fileList.remove(fileList.size() - 1);
        
        // Print the file names
        for (String file : fileList) {
            System.out.println(file);
        }
    }
    
}