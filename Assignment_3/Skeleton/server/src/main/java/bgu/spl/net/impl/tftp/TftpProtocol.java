    package bgu.spl.net.impl.tftp;

    import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
    import java.nio.file.Paths;
    import java.io.ByteArrayOutputStream;
    import java.io.File;
    import java.io.FileOutputStream;
    import java.io.IOException;
    import java.nio.charset.StandardCharsets;
    import java.util.ArrayList;
    import java.util.Arrays;
    import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

    import bgu.spl.net.api.BidiMessagingProtocol;
    import bgu.spl.net.srv.Connections;
    import bgu.spl.net.srv.ConnectionsImpl;

    class holder{
        static ConcurrentHashMap<Integer, Boolean> ids_login = new ConcurrentHashMap<>();
    }

    class UserNames {
        static ConcurrentHashMap<String, Integer> userNames2id = new ConcurrentHashMap<>();
    }

    class Ids {
        static ConcurrentHashMap<Integer, String> ids2UserNames = new ConcurrentHashMap<>();
    }

    enum TftpOpcode {
        RRQ((short) 1),
        WRQ((short) 2),
        DATA((short) 3),
        ACK((short) 4),
        ERROR((short) 5),
        DIRQ((short) 6),
        LOGRQ((short) 7),
        DELRQ((short) 8),
        BCAST((short) 9),
        DISC((short) 10);

        private final short value;

        TftpOpcode(short value) {
            this.value = value;
        }

        public short getValue() {
            return value;
        }

        public static TftpOpcode valueOf(short value) {
            for (TftpOpcode opcode : values()) {
                if (opcode.getValue() == value) {
                    return opcode;
                }
            }
            throw new IllegalArgumentException("Invalid TFTP opcode: " + value);
        }
    }

    public class TftpProtocol implements BidiMessagingProtocol<byte[]>  {

        private Map<Integer, byte[]> blockDataMap;
        private int lastSentBlockNumber = 0;
        private int lastAcknowledgedBlockNumber = 0;


        private int expectedBlockNumber = 1; // Initialize expected block number

        private boolean shouldTerminate;
        private int connectionId;
        private Connections<byte[]> connections;

        private FileOutputStream outputStream;

        private ConcurrentHashMap<Integer, String> id2fileName = new ConcurrentHashMap<Integer, String>();
        
        @Override
        public void start(int connectionId, Connections<byte[]> connections) {
            this.shouldTerminate = false;
            this.connectionId = connectionId;
            this.connections = connections;
            holder.ids_login.put(connectionId, false);
        }

        @Override
        public void process(byte[] message) {
            short opcode = decodeOpcode(message);
            TftpOpcode tftpOpcode = TftpOpcode.valueOf(opcode);

            switch (tftpOpcode) {
                case RRQ:
                    if(checkLogged(connectionId))
                        handleRRQPacket(message);
                    else
                        sendErrorPacket((short) 6, "You are not logged in. Please log in first.");
                    break;
                case WRQ:
                    if(checkLogged(connectionId))
                        handleWRQPacket(message);
                    else
                        sendErrorPacket((short) 6, "You are not logged in. Please log in first.");
                    break;
                case DATA:
                    handleData(message);
                    break;
                case ACK:
                    handleAckPacket(message);
                    break;
                case DIRQ:
                    if(checkLogged(connectionId))
                        handleDirqPacket(message);
                    else
                        sendErrorPacket((short) 6, "You are not logged in. Please log in first.");
                    break;
                case LOGRQ:
                    handleLogrqPacket(message);
                    break;
                case DELRQ:
                    if(checkLogged(connectionId))
                        handleDelrqPacket(message);
                    else
                        sendErrorPacket((short) 6, "You are not logged in. Please log in first.");
                    break;
                case DISC:
                    if(checkLogged(connectionId))
                        handleDiscPacket();
                    else
                        sendErrorPacket((short) 6, "You are not logged in. Please log in first.");
                    break;
                default:
                    // Handle unsupported opcode
                    sendErrorPacket((short) 4, "Illegal TFTP operation");
                    break;
            }
        }

        @Override
        public boolean shouldTerminate() {
            return shouldTerminate;
        } 

        private short decodeOpcode(byte[] message) {
            // Decode the opcode from the message
            // Extract the first two bytes from the message and convert them to a short
            return (short) ((message[0] << 8) | (message[1] & 0xff));
        }
        
        private void handleRRQPacket(byte[] message) {
            // Extract filename from the message
            String fileName = extractFileName(message);
        
            try {
                // Read file data from the server's Files folder
                byte[] fileData = readFileFromServer(fileName);
                
                // Send file data to the client using DATA packets
                sendFileDataToClient(fileData);
            } catch (NoSuchFileException e) {
                System.out.println("File not found: " + fileName);
                // Send error packet to the client indicating file not found
                sendErrorPacket((short) 1, "File not found: " + fileName);
            } catch (IOException e) {
                System.out.println("Failed to read file: " + e.getMessage());
                // Send error packet to the client indicating a general read error
                sendErrorPacket((short) 2, "Error reading file: " + fileName);
            } catch (Exception e) {
                System.out.println("Unhandled exception: " + e.getMessage());
                // Send error packet to the client indicating a server error
                sendErrorPacket((short) 2, "Server error while processing request for: " + fileName);
            }
        }
    
        
        private byte[] readFileFromServer(String fileName) throws IOException {
            Path filePath = Paths.get("Skeleton/server/Files", fileName);
            if (!Files.exists(filePath)) {
                throw new NoSuchFileException(filePath.toString());
            }
            return Files.readAllBytes(filePath);
        }
        
        private synchronized void handleWRQPacket(byte[] message) {
            // Extract filename from the message
            String fileName = extractFileName(message);
            Path filePath = Paths.get("Skeleton/server/Files", fileName);
            try {
                // Open the output stream for writing to the file
                if(!checkIfFileExist(fileName)){
                    id2fileName.put(connectionId, fileName);
                    outputStream = new FileOutputStream(filePath.toFile());
                    // Send ACK packet with block number 0 to indicate readiness to receive file
                    sendAckPacket((short) 0);
                }
                else
                    sendErrorPacket((short)5, "file already exists.");
            } catch (Exception e) {
                System.out.println("Error processing WRQ packet: " + e.getMessage());
                // Handle error
            }
        }

        private void handleData(byte[] dataPacket) {
            // Extract the block number from the data packet
            short blockNumber = (short) ((dataPacket[4] << 8) | (dataPacket[5] & 0xff));
        
            // Check if the block number is expected
            if (blockNumber == expectedBlockNumber) {
                // Write the data to the file
                try {
                    outputStream.write(dataPacket, 6, dataPacket.length - 6);
                    outputStream.flush(); // Flush the stream to ensure data is written immediately
                } catch (IOException e) {
                    // Handle IO exception
                    System.out.println("Error writing data to file: " + e.getMessage());
                    sendErrorPacket((short) 3, "Error writing data to file");
                    closeFileOutputStream();
                    return;
                }
        
                // Send ACK packet for the received block
                sendAckPacket(blockNumber++);
        
                // Increment the expected block number
                expectedBlockNumber++;
        
                // Check if it's the last packet
                if (dataPacket.length < 512) {
                    // File transfer is complete
                    System.out.println("File transfer complete.");
                    expectedBlockNumber = 1;
                    setLastAcknowledgmentNumber(0);
                    closeFileOutputStream();
                    handleBcastPacket(true, id2fileName.get(connectionId));
                }
            } else {
                // Out-of-order data packet received
                System.out.println("Received out-of-order packet.");
                sendAckPacket((short) (expectedBlockNumber - 1)); // Resend ACK for the last correct block
            }
        }

        private void handleAckPacket(byte[] message) {
            // Extract block number from the message
            short blockNumber = (short) ((message[2] << 8) | (message[3] & 0xff));
            System.out.println("Received ACK packet for block number: " + blockNumber); // Print the received ACK packet's block number
            if (blockNumber == getLastSentBlockNumber()) {
                updateLastAckBlockNumber(blockNumber);
                sendNextPacket();
            } else if(blockNumber == 1);
            else {
                // Handle out-of-order ACK or resend last packet if necessary
                System.out.println("Received out-of-order ACK for block number: " + blockNumber);
                if (blockDataMap.containsKey(getLastAcknowledgmentNumber() + 1)) {
                    connections.send(connectionId, blockDataMap.get(getLastAcknowledgmentNumber() + 1));// Resend last sent packet
                }
            }
        }
        
        private void handleDirqPacket(byte[] message) {
            // Get the list of files in the server's Files directory
            List<String> fileList = getFilesList();
            
            // Send the directory listing to the client as DATA packets
            sendDirectoryListingToClient(fileList);
        }
        
        private void handleLogrqPacket(byte[] message) {
            if(!holder.ids_login.get(connectionId)){
                // Check if the username is already logged in
                String username = extractUsername(message);
                if (UserNames.userNames2id.containsKey(username)) {
                    // Send error packet indicating the user is already logged in
                    sendErrorPacket((short) 4, "Username is taken."); 
                } else {
                    // Add the username to the ConcurrentHashMap and set the value to true
                    UserNames.userNames2id.put(username, this.connectionId);
                    Ids.ids2UserNames.put(connectionId, username);
                    holder.ids_login.replace(connectionId, true);
                    // Send ACK packet to acknowledge successful login
                    sendAckPacket(0);
                }
            }
            else sendErrorPacket((short)7, "user already logged in.");
        }
        
        private void handleDelrqPacket(byte[] message) {
            // Extract filename from the message
            String fileName = extractFileName(message);
            // Delete the file from the server
            boolean deletionSuccess = deleteFile(fileName);
            if (deletionSuccess) {
                // Broadcast to all logged-in users about the deletion
                handleBcastPacket(false, fileName);
            } else {
                // Send error packet indicating file deletion failure
                sendErrorPacket((short) 2, "File deletion failed");
            }
        }
        
        
        private void handleBcastPacket(boolean delOrAdd, String fileName) {
            // Determine the opcode for the broadcast packet
            short opcode = 9; // Opcode for BCAST packet
        
            // Determine the deleted/added indicator byte
            byte delAddedByte = (byte) (delOrAdd ? 1 : 0);
        
            // Convert the filename to bytes using UTF-8 encoding
            byte[] fileNameBytes = fileName.getBytes(StandardCharsets.UTF_8);
        
            // Calculate the size of the broadcast packet
            int packetSize = 3 + fileNameBytes.length + 1; // Opcode (2 bytes) + Filename (variable length) + Deleted/Added (1 byte)
        
            // Construct the broadcast packet
            byte[] bcastPacket = new byte[packetSize];
            bcastPacket[0] = (byte) ((opcode >> 8) & 0xFF); // Opcode High Byte
            bcastPacket[1] = (byte) (opcode & 0xFF); // Opcode Low Byte
            bcastPacket[2] = delAddedByte; // Deleted/Added byte
            System.arraycopy(fileNameBytes, 0, bcastPacket, 3, fileNameBytes.length); // Copy filename bytes
            bcastPacket[3 + fileNameBytes.length] = 0; // Null terminator for filename
        
            // Send the broadcast packet to all logged-in clients
            sendBroadcastPacket(bcastPacket);
            id2fileName.remove(connectionId);
        }
        
        private void handleDiscPacket() {
            String userName = Ids.ids2UserNames.get(connectionId);
            // Logic for handling DISC packets
            //shouldTerminate = true; // Set termination flag
            UserNames.userNames2id.remove(userName);
            Ids.ids2UserNames.remove(connectionId);
            holder.ids_login.replace(connectionId, false);
            sendAckPacket(0); // Send ACK packet for DISC
        }

        private void sendErrorPacket(short errorCode, String errorMsg) {
        // Construct the error packet
        byte[] errorPacket = new byte[4 + errorMsg.getBytes().length + 1];
        
        // Set opcode to ERROR (5)
        errorPacket[0] = 0;
        errorPacket[1] = 5;

        // Set error code
        errorPacket[2] = (byte) ((errorCode >> 8) & 0xff);
        errorPacket[3] = (byte) (errorCode & 0xff);

        // Set error message
        byte[] errorMsgBytes = errorMsg.getBytes(StandardCharsets.UTF_8);
        System.arraycopy(errorMsgBytes, 0, errorPacket, 4, errorMsgBytes.length);

        // Add null terminator
        errorPacket[4 + errorMsgBytes.length] = 0;

        // Send the error packet
        connections.send(connectionId, errorPacket);
        }
        
        private String extractUsername(byte[] message) {
            // Extract the username from the message
            return new String(Arrays.copyOfRange(message, 2, message.length - 1), StandardCharsets.UTF_8);
        }
        
        private String extractFileName(byte[] message) {
            // Extract the filename from the message
            return new String(Arrays.copyOfRange(message, 2, message.length - 1), StandardCharsets.UTF_8);
        }

        private synchronized boolean deleteFile(String fileName) {
            try {
                // Construct the path to the "Files" folder relative to the current working directory
                Path filePath = Paths.get("skeleton/server/Files/" + fileName);
                
                // Delete the file if it exists
                return Files.deleteIfExists(filePath);
            } catch (Exception e) {
                e.printStackTrace();
                return false;
            }
        }

        private void sendFileDataToClient(byte[] fileData) {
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

        private void sendNextPacket() {
            if (blockDataMap.containsKey(getLastAcknowledgmentNumber() + 1)) {
                byte[] packetToSend = blockDataMap.get(getLastAcknowledgmentNumber() + 1);
                connections.send(connectionId, packetToSend);
                setLastSentBlockNumber(getLastAcknowledgmentNumber() + 1);
            }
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

        private List<String> getFilesList() {
            List<String> fileList = new ArrayList<>();
            try {
                Path filesPath = Paths.get("Skeleton/server/Files");
                File[] files = filesPath.toFile().listFiles();
                if (files != null) {
                    for (File file : files) {
                        fileList.add(file.getName());
                    }
                }
            } catch (Exception e) {
                e.printStackTrace();
            }
            return fileList;
        }

        private void sendDirectoryListingToClient(List<String> fileList) {
            // Construct the directory listing as a string with filenames separated by null bytes
            StringBuilder directoryListing = new StringBuilder();
            for (String fileName : fileList) {
                directoryListing.append(fileName).append('\0'); // Append each filename followed by a null byte
            }
        
            // Convert the directory listing to bytes
            byte[] directoryListingBytes = directoryListing.toString().getBytes();
        
            // Split the directory listing into multiple DATA packets (if needed) and send them to the client
            List<byte[]> dataPackets = splitIntoPackets(directoryListingBytes, 3); // Opcode 3 for DATA packet
            for (byte[] packet : dataPackets) {
                // Send each data packet to the client
                connections.send(connectionId, packet);
            }
        }

        private void processData(byte[] data) {
            Path filePath = Paths.get("Skeleton/server/Files");
            // Generate a filename based on the connection ID and block number
            String fileName = filePath + "file_" + connectionId + "_" + expectedBlockNumber + ".dat";

            try (FileOutputStream fos = new FileOutputStream(fileName, true)) {
                fos.write(data);
            } catch (IOException e) {
                e.printStackTrace();
                // Handle file writing error
            }
        }   

        private void sendBroadcastPacket(byte[] bcastPacket) {
            // Iterate over all logged-in clients and send the broadcast packet to each one
            for (Integer clientId : holder.ids_login.keySet()) {
                if(holder.ids_login.get(clientId))
                    connections.send(clientId, bcastPacket);
            }
        }

        private void sendAckPacket(int blockNumber) {
            // Construct the ACK packet
            byte[] ackPacket = new byte[] {0, 4, (byte) ((blockNumber >> 8) & 0xff), (byte) (blockNumber & 0xff)};
            //System.out.println(Arrays.toString(ackPacket));
            // Send the ACK packet
            connections.send(connectionId, ackPacket);
        }

        private boolean checkLogged(int connectionId){
            return holder.ids_login.get(connectionId) && holder.ids_login.get(connectionId) != null;            
        }

        private void closeFileOutputStream() {
            try {
                if (outputStream != null) {
                    outputStream.close();
                }
            } catch (IOException e) {
                System.out.println("Error closing file output stream: " + e.getMessage());
                // Handle error
            }
        }

        private boolean checkIfFileExist(String fileName) {
            Path filePath = Paths.get("Skeleton/server/Files", fileName);
            boolean exists = Files.exists(filePath);

            return exists;
        }

        private synchronized void updateLastAckBlockNumber(int blockNumber){
            lastAcknowledgedBlockNumber = blockNumber;
        }

        private synchronized int getLastAcknowledgmentNumber(){
            return lastAcknowledgedBlockNumber;
        }

        private synchronized void setLastAcknowledgmentNumber(int num){
            lastAcknowledgedBlockNumber = num;
        }

        private synchronized int getLastSentBlockNumber(){
            return lastSentBlockNumber;
        }

        private synchronized void setLastSentBlockNumber(int num){
            lastSentBlockNumber = num;
        }
    }
        
    

