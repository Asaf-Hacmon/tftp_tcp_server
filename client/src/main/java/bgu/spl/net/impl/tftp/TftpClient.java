package bgu.spl.net.impl.tftp;

    import bgu.spl.net.api.MessageEncoderDecoder;
    import bgu.spl.net.api.MessagingProtocol;
    import java.io.*;
    import java.net.Socket;
    import java.nio.charset.StandardCharsets;
    import java.nio.file.Files;
    import java.nio.file.Path;
    import java.nio.file.Paths;

    public class TftpClient {
        private final String host;
        private final int port;
        private final MessageEncoderDecoder<byte[]> encdec;
        private final MessagingProtocol<byte[]> protocol;
        private Socket socket;
        private InputStream in;
        private OutputStream out;
        private boolean connected = true;
        private Thread inputThread, listeningThread;
        private String fileToSend = null;
        private boolean DIRQFlag = false;
        

        private NamedOutputStream currentNamedOutStream = null;  // Field to hold the current active file stream

        public TftpClient(String host, int port, MessageEncoderDecoder<byte[]> encdec, MessagingProtocol<byte[]> protocol) {
            this.host = host;
            this.port = port;
            this.encdec = encdec;
            this.protocol = protocol;
        }

        public NamedOutputStream getNamedOutputStream() {
            return currentNamedOutStream;
        }

        public void resetNamedOutputStream() {
            if (currentNamedOutStream != null) {
                try {
                    currentNamedOutStream.close();
                } catch (IOException e) {
                    System.err.println("Failed to close file stream: " + e.getMessage());
                }
                currentNamedOutStream = null;
            }
        }

        public void connect() throws IOException {
            socket = new Socket(host, port);
            in = new BufferedInputStream(socket.getInputStream());
            out = new BufferedOutputStream(socket.getOutputStream());
            System.out.println("Connected to the server at " + host + ":" + port); // Display connection message
            startListening();
            startKeyboardInput();
        }

        private void startListening() {
            listeningThread = new Thread(() -> {
                try {
                    int read;
                    while (!protocol.shouldTerminate() && (read = in.read()) != -1) {
                        byte[] response = encdec.decodeNextByte((byte) read);
                        if (response != null) {
                            protocol.process(response);
                        }
                    }
                } catch (IOException ex) {
                    System.out.println("Error in receiving data: " + ex.getMessage());
                } finally {
                    try {
                        socket.close();
                    } catch (IOException ex) {
                        System.err.println("Error closing socket: " + ex.getMessage());
                    }
                }
            });
            listeningThread.start();
        }

        private void startKeyboardInput() {
            inputThread = new Thread(() -> {
                try {
                    BufferedReader reader = new BufferedReader(new InputStreamReader(System.in));
                    while (!protocol.shouldTerminate() && connected) {
                        String line = reader.readLine();
                        if (line != null) {
                            handleCommand(line);
                        }
                    }
                } catch (IOException ex) {
                    System.out.println("Error handling input: " + ex.getMessage());
                }
            });
            inputThread.start();
        }

        private synchronized void handleCommand(String line) {
            try {
                String[] parts = line.split(" ", 2);
                String cmd = parts[0].toUpperCase();
                switch (cmd) {
                    case "LOGRQ":
                    case "DELRQ":
                    case "DISC":
                        sendRequest(line.getBytes(StandardCharsets.UTF_8));
                        break;
                    case "DIRQ":
                        DIRQFlag = true;
                        sendRequest(line.getBytes(StandardCharsets.UTF_8));
                        break;
                    case "RRQ":
                        handleFileRequest(cmd, parts);
                        break;
                    case "WRQ":
                        handleWRQ(parts[1].trim());
                        break;
                    default:
                        System.out.println("Unknown command: " + line);
                }
            } catch (IOException ex) {
                System.out.println("Error sending request: " + ex.getMessage());
            }
        }

        private void handleFileRequest(String cmd, String[] parts) throws IOException {
            if (currentNamedOutStream != null) {
                System.out.println("Another file transfer is in progress. Please wait until it completes.");
                return;
            }
        
            if (parts.length > 1) {
                String filename = parts[1].trim();
                if ("RRQ".equals(cmd) && new File(filename).exists()) {
                    System.out.println("file already exists");
                    return;
                }

                currentNamedOutStream = new NamedOutputStream(filename);
                sendRequest((cmd + " " + filename).getBytes(StandardCharsets.UTF_8));
            } else {
                System.out.println("Filename is missing.");
            }
        }

        private void sendRequest(byte[] data) throws IOException {
            byte[] encoded = encdec.encode(data);
            out.write(encoded);
            out.flush();
        }

        public static void main(String[] args) throws IOException {
            TftpClient client = new TftpClient("10.100.102.21", 7777, new TftpClientEncDec(), new TftpClientProtocol());
             ((TftpClientProtocol)client.protocol).setClient(client); // Set the client reference
            client.connect();
        }

        public synchronized void sendData(byte[] data) throws IOException {
            byte[] encoded = encdec.encode(data);
            out.write(encoded);
            out.flush();
        }

        public synchronized void sendAck(byte[] ackPacket) throws IOException {
            out.write(ackPacket);
            out.flush();
        }

        public String getFileToSend(){
            return fileToSend;
        }

        public TftpClientEncDec getEncDec(){
            return (TftpClientEncDec)encdec;
        }

        public OutputStream getOut(){
            return out;
        }

        private void handleWRQ(String filename) throws IOException{
            if(filename.length() >= 1 && checkIfFileExist(filename)){
                fileToSend = filename;
                sendRequest(("WRQ " + filename).getBytes(StandardCharsets.UTF_8));
            }
            else
                System.out.println("Filename is missing.");
        }

        private boolean checkIfFileExist(String fileName) {
            Path filePath = Paths.get(fileName);
            boolean exists = Files.exists(filePath);

            return exists;
        }

        public void setfileToSend(String fileName){
            fileToSend = null;
        }

        public boolean getDIRQFlag(){
            return DIRQFlag;
        }

        public void setDIRQFlag(boolean bool){
            DIRQFlag = bool;
        }

    }