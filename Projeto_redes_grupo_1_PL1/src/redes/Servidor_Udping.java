package redes;

import java.net.*;
import java.nio.charset.StandardCharsets;
import java.text.SimpleDateFormat;
import java.util.Date;

// servidor udp para responder a pings
// fica a escutar na porta 5001 e responde PONG N a cada PING N que recebe
// demonstra que o udp nao tem ligacao - recebe um pacote responde pronto
public class Servidor_Udping {

    // porta onde ficamos a escutar
    private static final int PORTA = 5001;

    private static final SimpleDateFormat DATA = new SimpleDateFormat("HH:mm:ss");

    public static void main(String[] args) {
        int porta = PORTA;

        // podemos passar outra porta como argumento
        if (args.length >= 1) {
            try { porta = Integer.parseInt(args[0]); }
            catch (NumberFormatException e) {
                System.err.println("porta invalida, usando " + PORTA);
            }
        }

        System.out.println("Servidor UDP Ping na porta " + porta);
        System.out.println("Ctrl+C para parar.");

        // o DatagramSocket nao tem accept() - so abre e fica a receber
        try (DatagramSocket socket = new DatagramSocket(porta)) {
            byte[] buf = new byte[512];

            while (true) {
                // esperamos por um pacote - bloqueia ate chegar alguma coisa
                DatagramPacket pedido = new DatagramPacket(buf, buf.length);
                socket.receive(pedido);

                String msg = new String(
                    pedido.getData(), 0, pedido.getLength(),
                    StandardCharsets.UTF_8).trim();

                log("RECV", pedido.getAddress().getHostAddress() + ":" + pedido.getPort(), msg);

                // so respondemos a mensagens que comecem por PING
                if (msg.toUpperCase().startsWith("PING")) {
                    // transformamos PING N em PONG N
                    String pong = "PONG" + msg.substring(4);
                    byte[] resposta = pong.getBytes(StandardCharsets.UTF_8);

                    DatagramPacket reply = new DatagramPacket(
                        resposta, resposta.length,
                        pedido.getAddress(), pedido.getPort());
                    socket.send(reply);

                    log("SEND", pedido.getAddress().getHostAddress() + ":" + pedido.getPort(), pong);
                } else {
                    // mensagem desconhecida - ignoramos
                    log("WARN", pedido.getAddress().getHostAddress(), "mensagem ignorada: " + msg);
                }
            }
        } catch (Exception e) {
            System.err.println("erro no servidor udp: " + e.getMessage());
        }
    }

    private static void log(String nivel, String origem, String msg) {
        System.out.println(DATA.format(new Date()) + " | " + nivel + " | " + origem + " | " + msg);
    }
}