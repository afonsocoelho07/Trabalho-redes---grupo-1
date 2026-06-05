package redes;

import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.text.SimpleDateFormat;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

// servidor principal do projeto
// trata de aceitar clientes, criar sessoes e manter tudo a funcionar
public class Servidor {

    // porta onde o servidor fica a escutar
    private static final int PORT = 5000;

    // numero maximo de clientes em simultâneo
    private static final int POOL_SIZE = 20;

    // se o cliente nao escrever nada durante 30 segundos, chutamos ele
    private static final int SO_TIMEOUT = 30_000;

    // tamanho maximo de ficheiro que aceitamos (5 megabytes)
    private static final long MAX_FILE = 5L * 1024 * 1024;

    // tamanho maximo de uma mensagem de chat
    private static final int MAX_MSG = 2048;

    // pasta onde guardamos os ficheiros que os clientes enviam
    private static final Path UPLOADS = Paths.get("uploads").toAbsolutePath().normalize();

    // mapa de nick -> sessao do cliente (usado para mensagens privadas e listagem)
    // usamos ConcurrentHashMap para nao ter problemas com varias threads a aceder ao mesmo tempo
    static final ConcurrentHashMap<String, ClientHandler> porNick = new ConcurrentHashMap<>();

    // conjunto com todos os clientes ligados (para broadcast)
    static final Set<ClientHandler> todos = ConcurrentHashMap.newKeySet();

    // contador para dar um id unico a cada cliente que se liga
    private static final AtomicInteger proximoId = new AtomicInteger(1);

    // formato da data para os logs
    private static final SimpleDateFormat DATA = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");

    // escreve uma linha de log com timestamp, nivel e mensagem
    static void log(String nivel, int cid, String msg) {
        String ts = DATA.format(new Date());
        String quem = cid > 0 ? "cliente=" + cid + " | " : "";
        System.out.println(ts + " | " + nivel + " | " + quem + msg);
    }

    // envia uma mensagem a todos os clientes registados, excepto ao que a enviou
    static void broadcast(String msg, ClientHandler excluir) {
        for (ClientHandler c : todos) {
            if (c != excluir && c.temNick()) {
                c.envia(msg);
            }
        }
    }

    public static void main(String[] args) throws IOException {
        // cria a pasta de uploads se ainda nao existir
        Files.createDirectories(UPLOADS);

        // criamos o pool de threads com limite fixo
        // assim nunca temos mais de POOL_SIZE clientes ao mesmo tempo
        ExecutorService pool = Executors.newFixedThreadPool(POOL_SIZE);

        try (ServerSocket servidor = new ServerSocket(PORT)) {
            // mensagem de arranque conforme pedido no enunciado
            System.out.println("Servidor iniciado na porta " + PORT);
            System.out.println("A aguardar clientes...");
            log("INFO", 0, "Servidor iniciado na porta " + PORT);

            // ciclo infinito a aceitar clientes
            while (true) {
                try {
                    Socket cliente = servidor.accept();
                    int id = proximoId.getAndIncrement();
                    ClientHandler handler = new ClientHandler(cliente, id);
                    todos.add(handler);
                    // entregamos o cliente ao pool para ser tratado numa thread separada
                    pool.submit(handler);
                } catch (IOException e) {
                    log("ERROR", 0, "erro ao aceitar ligacao: " + e.getMessage());
                }
            }
        } finally {
            pool.shutdown();
        }
    }

    // -------------------------------------------------------------------------
    // ClientHandler - trata de um cliente do inicio ao fim
    // corre numa thread do pool
    // -------------------------------------------------------------------------
    static class ClientHandler implements Runnable {

        private final Socket socket;
        private final int id;

        // nick do cliente, null enquanto nao fizer NICK
        private volatile String nick = null;

        // stream de escrita para este cliente
        private BufferedWriter saida;

        ClientHandler(Socket socket, int id) {
            this.socket = socket;
            this.id = id;
        }

        // diz se o cliente ja se registou com um nick
        boolean temNick() {
            return nick != null;
        }

        // envia uma linha de texto ao cliente
        // synchronized para nao misturar linhas de threads diferentes
        synchronized void envia(String msg) {
            if (saida == null) return;
            try {
                saida.write(msg);
                saida.write("\n");
                saida.flush();
            } catch (IOException e) {
                log("ERROR", id, "falhou ao enviar: " + e.getMessage());
            }
        }

        @Override
        public void run() {
            String remoto = socket.getRemoteSocketAddress().toString();
            log("INFO", id, "nova ligacao de " + remoto);

            try {
                // timeout de leitura - se o cliente ficar quieto 30s, damos timeout
                socket.setSoTimeout(SO_TIMEOUT);

                // abrimos os streams com UTF-8 explícito para nao ter problemas de encoding
                try (
                    BufferedReader entrada = new BufferedReader(
                        new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
                    BufferedWriter escritor = new BufferedWriter(
                        new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8))
                ) {
                    this.saida = escritor;
                    String linha;

                    // lemos linha a linha ate o cliente fechar ou dar QUIT
                    while ((linha = entrada.readLine()) != null) {
                        linha = linha.trim();
                        if (linha.isEmpty()) continue;

                        log("RECV", id, linha);
                        String resposta = trata(linha, entrada);
                        if (resposta != null) envia(resposta);

                        // se foi QUIT saimos do ciclo
                        if (linha.toUpperCase().startsWith("QUIT")) break;
                    }

                } catch (SocketTimeoutException e) {
                    // cliente ficou inativo - avisamos e fechamos
                    log("WARN", id, "timeout de inatividade");
                    if (saida != null) {
                        try {
                            saida.write("408 timeout\n");
                            saida.flush();
                        } catch (IOException ignorado) {}
                    }
                }

            } catch (IOException e) {
                log("ERROR", id, "erro de I/O: " + e.getMessage());
            } finally {
                // limpeza garantida - mesmo que tenha dado erro no meio
                limpa(remoto);
            }
        }

        // processa um comando recebido e devolve a resposta
        private String trata(String linha, BufferedReader entrada) throws IOException {
            // separamos o comando dos argumentos
            String[] partes = linha.trim().split("\\s+", 2);
            String cmd = partes[0].toUpperCase();
            String arg = partes.length > 1 ? partes[1] : "";

            // antes de ter nick so pode usar NICK, HELP e QUIT
            if (!temNick() && !cmd.equals("NICK") && !cmd.equals("HELP") && !cmd.equals("QUIT")) {
                return "401 registe-se primeiro com NICK <nome>";
            }

            // encaminhamos para o metodo certo consoante o comando
            switch (cmd) {
                case "NICK":  return fazNick(arg.trim());
                case "HELP":  return fazHelp();
                case "WHO":   return fazWho();
                case "MSG":   return fazMsg(arg);
                case "PM":    return fazPm(arg);
                case "SEND":  return fazSend(arg.trim(), entrada);
                case "QUIT":  return fazQuit();
                default:      return "400 comando desconhecido";
            }
        }

        // regista o nick do cliente
        private String fazNick(String nome) {
            // validamos o comprimento
            if (nome.isEmpty() || nome.length() < 3 || nome.length() > 20)
                return "400 nome invalido";

            // so letras, numeros e underscore
            if (!nome.matches("[a-zA-Z0-9_]+"))
                return "400 nome invalido";

            // verificamos se o nome ja esta em uso
            if (porNick.containsKey(nome))
                return "409 nome ja utilizado";

            // se ja tinha nick anterior, removemos do mapa
            if (nick != null) porNick.remove(nick);

            nick = nome;
            porNick.put(nick, this);
            log("INFO", id, nick + " registado de " + socket.getRemoteSocketAddress());
            return "200 bem-vindo " + nick;
        }

        // lista os comandos disponiveis
        private String fazHelp() {
            return "200 comandos: NICK <nome> | WHO | MSG <texto> | PM <nick> <texto> | SEND <ficheiro> | QUIT";
        }

        // lista os utilizadores ligados
        private String fazWho() {
            String lista = String.join(", ", porNick.keySet());
            return "200 utilizadores: " + (lista.isEmpty() ? nick : lista);
        }

        // envia mensagem para todos os outros clientes
        private String fazMsg(String texto) {
            if (texto.isEmpty())         return "400 formato: MSG <texto>";
            if (texto.length() > MAX_MSG) return "400 mensagem demasiado longa";
            broadcast("MSG " + nick + ": " + texto, this);
            log("INFO", id, nick + " enviou MSG");
            return "200 mensagem enviada";
        }

        // envia mensagem privada para um cliente especifico
        private String fazPm(String arg) {
            String[] p = arg.split("\\s+", 2);
            if (p.length < 2 || p[1].isEmpty())
                return "400 formato: PM <nick> <texto>";
            String destino = p[0];
            String texto   = p[1];
            if (texto.length() > MAX_MSG) return "400 mensagem demasiado longa";

            // procuramos o destinatario no mapa
            ClientHandler dest = porNick.get(destino);
            if (dest == null) return "404 utilizador nao encontrado";

            dest.envia("PM " + nick + ": " + texto);
            log("INFO", id, nick + " enviou PM para " + destino);
            return "200 mensagem privada enviada";
        }

        // trata a saida limpa do cliente
        private String fazQuit() {
            log("INFO", id, (nick != null ? nick : "anonimo") + " saiu com QUIT");
            return "200 adeus";
        }

        // recebe um ficheiro do cliente usando protocolo length-prefix
        //
        // formato do que chega pela rede:
        //   [int: tamanho do nome]   - 4 bytes
        //   [bytes: nome em UTF-8]   - tamanho lido acima
        //   [long: tamanho do ficheiro] - 8 bytes
        //   [bytes: conteudo]        - tamanho lido acima, em bocados de 8192
        private String fazSend(String nomeFicheiro, BufferedReader entradaTexto) throws IOException {
            DataInputStream dis = new DataInputStream(socket.getInputStream());

            // lemos o tamanho do nome
            int tamNome;
            try { tamNome = dis.readInt(); }
            catch (EOFException e) { return "400 erro na transferencia"; }

            if (tamNome <= 0 || tamNome > 512) return "400 nome invalido";

            // lemos o nome do ficheiro
            byte[] bytesNome = leExatamente(dis, tamNome);
            String nome = new String(bytesNome, StandardCharsets.UTF_8);

            // validamos o nome - sem caracteres esquisitos nem tentativas de sair da pasta
            if (!nome.matches("[\\w.\\-]+")) return "400 nome invalido";
            if (nome.contains("..") || nome.contains("/") || nome.contains("\\"))
                return "400 nome invalido";

            // lemos o tamanho do ficheiro
            long tamFich;
            try { tamFich = dis.readLong(); }
            catch (EOFException e) { return "400 erro na transferencia"; }

            // rejeitamos ficheiros vazios ou demasiado grandes
            if (tamFich <= 0)           return "400 ficheiro vazio";
            if (tamFich > MAX_FILE)     return "400 tamanho excede limite";

            // verificamos que o caminho final fica dentro da pasta de uploads
            // defesa contra path traversal - ex: "../../passwd"
            Path destino = UPLOADS.resolve(nome).normalize();
            if (!destino.startsWith(UPLOADS)) return "400 nome invalido";

            // lemos o conteudo e guardamos no disco em bocados de 8192 bytes
            try (FileOutputStream fos = new FileOutputStream(destino.toFile())) {
                byte[] buf = new byte[8192];
                long resta = tamFich;
                while (resta > 0) {
                    int paraLer = (int) Math.min(buf.length, resta);
                    int n = dis.read(buf, 0, paraLer);
                    // se recebemos -1 é porque a ligacao caiu a meio
                    if (n < 0) return "400 erro na transferencia";
                    fos.write(buf, 0, n);
                    resta -= n;
                }
            }

            log("INFO", id, "ficheiro recebido " + nome + " " + tamFich + " bytes");
            return "200 ficheiro recebido " + nome + " " + tamFich + " bytes";
        }

        // le exactamente n bytes do stream
        // o read normal pode devolver menos do que pedimos, por isso usamos um ciclo
        private byte[] leExatamente(DataInputStream dis, int n) throws IOException {
            byte[] buf = new byte[n];
            int lido = 0;
            while (lido < n) {
                int got = dis.read(buf, lido, n - lido);
                if (got < 0) throw new EOFException("ligacao fechou antes de acabar");
                lido += got;
            }
            return buf;
        }

        // faz a limpeza quando o cliente sai (com ou sem QUIT)
        private void limpa(String remoto) {
            todos.remove(this);
            if (nick != null) {
                porNick.remove(nick);
                // avisamos os outros que este utilizador saiu
                broadcast("** " + nick + " saiu **", null);
            }
            try { socket.close(); } catch (IOException ignorado) {}
            log("INFO", id, "sessao terminada (" + remoto + ")");
        }
    }
}