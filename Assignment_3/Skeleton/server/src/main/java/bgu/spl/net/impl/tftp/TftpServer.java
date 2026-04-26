package bgu.spl.net.impl.tftp;

import bgu.spl.net.srv.ConnectionsImpl;
import bgu.spl.net.srv.Server;

public class TftpServer {
        public static void main(String[] args) {

        // you can use any server... 
        Server.threadPerClient(
                7777, //port
                () -> new TftpProtocol(), //protocol factory
                () -> new TftpEncoderDecoder(), //message encoder decoder factory
                new ConnectionsImpl<>()
        ).serve();
    }
}
