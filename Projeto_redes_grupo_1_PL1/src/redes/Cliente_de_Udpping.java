package redes;

import java.net.*;
import java.nio.charset.StandardCharsets;

// cliente udp que envia pings e mede quanto tempo demoram as respostas
// no final mostra estatisticas: pacotes perdidos, rtt minimo/medio/maximo
// uso: java udp.UdpPingClient [host] [porta] [numero de pings] [timeout em ms]
public class Cliente_de_Udpping {

    // valores por defeito
    private static final String HOST_PAD   = "127.0.0.1";
    private static final int    PORTA_PAD  = 5001;
    private static final int    PINGS_PAD  = 10;
    private static final int    TIMEOUT_PAD = 1000; // 1 segundo para cada ping

    public static void main(String[] args) {
        String host   = HOST_PAD;
        int porta     = PORTA_PAD;
        int nPings    = PINGS_PAD;
        int timeout   = TIMEOUT_PAD;

        // lemos os argumentos se foram passados
        if (args.length >= 1) host   = args[0];
        if (args.length >= 2) { try { porta   = Integer.parseInt(args[1]); } catch (NumberFormatException e) {} }
        if (args.length >= 3) { try { nPings  = Integer.parseInt(args[2]); } catch (NumberFormatException e) {} }
        if (args.length >= 4) { try { timeout = Integer.parseInt(args[3]); } catch (NumberFormatException e) {} }

        System.out.println("UDP Ping para " + host + ":" + porta + " | " + nPings + " pacotes | timeout=" + timeout + "ms");
        System.out.println("-----------------------------------------------------------");

        // resolvemos o endereco do servidor
        InetAddress addr;
        try { addr = InetAddress.getByName(host); }
        catch (UnknownHostException e) {
            System.err.println("host desconhecido: " + host);
            return;
        }

        // contadores para as estatisticas no final
        int  recebidos = 0;
        long minRtt    = Long.MAX_VALUE;
        long maxRtt    = Long.MIN_VALUE;
        long somaRtt   = 0;

        // criamos o socket sem porta fixa - o sistema operativo atribui uma
        try (DatagramSocket socket = new DatagramSocket()) {
            // se nao chegar resposta em 'timeout' ms, o receive() lanca excecao
            socket.setSoTimeout(timeout);

            for (int seq = 1; seq <= nPings; seq++) {
                // montamos o pacote PING N
                String msg    = "PING " + seq;
                byte[] dados  = msg.getBytes(StandardCharsets.UTF_8);
                DatagramPacket envio = new DatagramPacket(dados, dados.length, addr, porta);

                // guardamos o tempo antes de enviar para calcular o rtt depois
                long antes = System.currentTimeMillis();
                socket.send(envio);

                // buffer para a resposta
                byte[] bufResp        = new byte[512];
                DatagramPacket resposta = new DatagramPacket(bufResp, bufResp.length);

                try {
                    socket.receive(resposta);
                    long rtt   = System.currentTimeMillis() - antes;
                    String rep = new String(resposta.getData(), 0, resposta.getLength(),
                                           StandardCharsets.UTF_8).trim();

                    System.out.printf("Seq %2d: %-12s | RTT = %d ms%n", seq, rep, rtt);

                    // actualizamos os contadores
                    recebidos++;
                    somaRtt += rtt;
                    if (rtt < minRtt) minRtt = rtt;
                    if (rtt > maxRtt) maxRtt = rtt;

                } catch (SocketTimeoutException e) {
                    // nao chegou resposta dentro do tempo - pacote perdido
                    System.out.printf("Seq %2d: sem resposta (perdido)%n", seq);
                }
            }

        } catch (Exception e) {
            System.err.println("erro: " + e.getMessage());
            return;
        }

        // calculamos e mostramos as estatisticas finais
        int    perdidos  = nPings - recebidos;
        double percPerda = nPings > 0 ? (100.0 * perdidos / nPings) : 0;

        System.out.println("-----------------------------------------------------------");
        System.out.printf("Pacotes enviados   : %d%n",  nPings);
        System.out.printf("Respostas recebidas: %d%n",  recebidos);
        System.out.printf("Perdas             : %.0f%%%n", percPerda);
        if (recebidos > 0) {
            System.out.printf("RTT minimo         : %d ms%n",   minRtt);
            System.out.printf("RTT medio          : %.1f ms%n", (double) somaRtt / recebidos);
            System.out.printf("RTT maximo         : %d ms%n",   maxRtt);
        } else {
            System.out.println("nenhuma resposta recebida - o servidor udp esta a correr?");
        }
    }
}