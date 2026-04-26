package bgu.spl.net.impl.tftp;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

public class NamedOutputStream {
    private FileOutputStream stream;
    private File file;
    private boolean isComplete = false;

    public NamedOutputStream(String filename) throws IOException {
        this.file = new File(filename);
        if (this.file.exists()) {
            throw new IOException("file already exists");
        }
        this.stream = new FileOutputStream(file);
    }

    public synchronized void writeData(byte[] data, int offset, int length) throws IOException {
        stream.write(data, offset, length);
    }

    public synchronized void close() throws IOException {
        stream.close();
        isComplete = true;
    }

    public boolean isComplete() {
        return isComplete;
    }

    public String getFilename() {
        return file.getName();
    }

    
    // Deletes the file if incomplete or error occurs
    public void delete() {
        if (!isComplete) {
            try {
                close();
                Path path = file.toPath();
                boolean deleted = Files.deleteIfExists(path);
                if (!deleted) {
                    System.out.println("No file was deleted.");
                } else {
                    System.out.println("File deleted successfully.");
                }
            } catch (IOException e) {
                System.err.println("Failed to delete file: " + e.getMessage());
            }
        }
    }
}