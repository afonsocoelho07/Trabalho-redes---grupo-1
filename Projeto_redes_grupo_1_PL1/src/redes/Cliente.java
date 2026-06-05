package redes;

import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;

// cliente de linha de comandos para ligar ao servidor
// tem duas threads: uma para escrever e outra para receber
// assim conseguimos receber mensagens dos outros enquanto escrevemos
public class Cliente {

    // host e porta por defeito - podem ser passados como argumentos
    private static final String HOST_PADRAO = "127.0.0.1";
    private static final int PORTA_PADRAO   = 5000;

    // esta flag é partilhada entre as duas threads
    // quando passa a false, ambas param
    private static volatile boolean ativo = true;

    public static void main(String[] args) throws IOException {
        String host = HOST_PADRAO;
        int porta   = PORTA_PADRAO;

        // se passaram argumentos na linha de comandos, usamos esses
        if (args.length >= 1) host  = args[0];
        if (args.length >= 2) {
            try { porta = Integer.parseInt(args[1]); }
            catch (NumberFormatException e) {
                System.err.println("porta invalida, usando " + PORTA_PADRAO);
            }
        }

        System.out.println("A ligar a " + host + ":" + porta + " ...");

        try (Socket socket = new Socket(host, porta)) {
            System.out.println("Ligado! Escreva HELP para ver os comandos.");

            // streams de comunicação com o servidor, todos em UTF-8
            BufferedReader entrada = new BufferedReader(
                new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
            BufferedWriter saida = new BufferedWriter(
                new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8));
            BufferedReader teclado = new BufferedReader(
                new InputStreamReader(System.in, StandardCharsets.UTF_8));

            // thread de receção - fica a ouvir o servidor e imprime o que chega
            // é daemon para fechar automaticamente quando o programa principal sair
            Thread recetor = new Thread(() -> {
                try {
                    String linha;
                    while ((linha = entrada.readLine()) != null) {
                        System.out.println(linha);
                    }
                } catch (IOException e) {
                    if (ativo) System.out.println("[INFO] servidor fechou a ligacao.");
                } finally {
                    ativo = false;
                }
            }, "thread-recetor");
            recetor.setDaemon(true);
            recetor.start();

            // thread principal - lê do teclado e envia para o servidor
            System.out.print(">> ");
            System.out.flush();

            String linha;
            while (ativo && (linha = teclado.readLine()) != null) {
                linha = linha.trim();

                if (linha.isEmpty()) {
                    System.out.print(">> ");
                    System.out.flush();
                    continue;
                }

                // SEND é tratado de forma especial porque envia dados binários
                if (linha.toUpperCase().startsWith("SEND ")) {
                    String caminho = linha.substring(5).trim();
                    enviaficheiro(socket, saida, caminho);
                    System.out.print(">> ");
                    System.out.flush();
                    continue;
                }

                // para todos os outros comandos, enviamos como linha de texto normal
                saida.write(linha);
                saida.write("\n");
                saida.flush();

                if (linha.toUpperCase().equals("QUIT")) {
                    ativo = false;
                }

                System.out.print(">> ");
                System.out.flush();
            }

        } catch (ConnectException e) {
            System.err.println("nao foi possivel ligar a " + host + ":" + porta);
            System.err.println("o servidor esta a correr?");
        } catch (IOException e) {
            if (ativo) System.err.println("erro de ligacao: " + e.getMessage());
        }

        System.out.println("Desligado.");
    }

    // envia um ficheiro para o servidor
    //
    // o protocolo é assim (tudo em bytes):
    //   1. enviamos o comando SEND como texto normal
    //   2. depois enviamos o nome em formato length-prefix: [int tamanho][bytes nome]
    //   3. depois o ficheiro: [long tamanho][bytes conteudo]
    private static void enviaficheiro(Socket socket, BufferedWriter saidaTexto, String caminho) {
        Path path = Paths.get(caminho);

        // verificações basicas antes de tentar enviar
        if (!Files.exists(path) || !Files.isRegularFile(path)) {
            System.out.println("[ERRO] ficheiro nao encontrado: " + caminho);
            return;
        }

        long tamanho;
        try { tamanho = Files.size(path); }
        catch (IOException e) {
            System.out.println("[ERRO] nao foi possivel ler o tamanho: " + e.getMessage());
            return;
        }

        if (tamanho == 0) {
            System.out.println("[ERRO] ficheiro vazio");
            return;
        }

        // verificamos o limite de 5MB no cliente tambem
        if (tamanho > 5L * 1024 * 1024) {
            System.out.println("[ERRO] ficheiro maior que 5MB");
            return;
        }

        String nome       = path.getFileName().toString();
        byte[] bytesNome  = nome.getBytes(StandardCharsets.UTF_8);

        System.out.println("[INFO] a enviar " + nome + " (" + tamanho + " bytes)...");

        try {
            // primeiro avisamos o servidor em modo texto
            saidaTexto.write("SEND " + nome);
            saidaTexto.write("\n");
            saidaTexto.flush();

            // pequena pausa para o servidor mudar para modo de leitura binaria
            Thread.sleep(50);

            // agora enviamos os dados binarios pelo mesmo socket
            DataOutputStream dos = new DataOutputStream(socket.getOutputStream());
            dos.writeInt(bytesNome.length);   // tamanho do nome
            dos.write(bytesNome);             // nome em UTF-8
            dos.writeLong(tamanho);           // tamanho do ficheiro

            // enviamos o conteudo em bocados de 8192 bytes
            try (InputStream fis = Files.newInputStream(path)) {
                byte[] buf = new byte[8192];
                int n;
                while ((n = fis.read(buf)) != -1) {
                    dos.write(buf, 0, n);
                }
            }
            dos.flush();
            // a resposta do servidor vai aparecer pela thread de receção

        } catch (IOException | InterruptedException e) {
            System.out.println("[ERRO] falhou ao enviar: " + e.getMessage());
        }
    }
}