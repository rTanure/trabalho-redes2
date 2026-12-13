// Cliente de arquivos sobre UDP.
//
// Uso: ./bin/cliente -servidores 127.0.0.1:9000,192.168.0.20:9000
//
// Se mais de um servidor for informado, o cliente mede o RTT de cada um
// e conecta no mais rápido (mini-CDN). Depois pede a senha e abre o prompt.
package main

import (
	"bufio"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"golang.org/x/term"

	"udpft/protocolo"
)

const ajuda = `Comandos:
  ls                    lista os arquivos do servidor
  download <nome>       baixa um arquivo (salva na pasta de downloads)
  upload <caminho>      envia um arquivo local para o servidor
  migrar                troca a porta local (simula troca de rede; o login continua)
  help                  mostra esta ajuda
  exit                  sai
(também aceita: lista, baixar, enviar, ajuda, sair)`

func main() {
	servidores := flag.String("servidores", "127.0.0.1:9000", "lista de servidores separados por vírgula")
	url := flag.String("url", "", "nome DNS dos servidores (ex.: servidores.grupo.com); usa todos os IPs do nome")
	porta := flag.Int("porta", 9000, "porta UDP dos servidores encontrados pelo DNS")
	senhaFlag := flag.String("senha", "", "senha (se não informar, o cliente pergunta)")
	pasta := flag.String("pasta", "downloads", "pasta onde salvar os downloads")
	flag.IntVar(&protocolo.Janela, "janela", 64, "tamanho da janela de envio (pacotes)")
	flag.Parse()

	entrada := bufio.NewScanner(os.Stdin)

	// 1) Monta a lista de servidores candidatos:
	//    -url sozinha usa só a lista da URL; -servidores junto soma as duas.
	var candidatos []string
	if *url != "" {
		lista, err := buscarServidores(*url, *porta)
		if err != nil {
			log.Fatal(err)
		}
		candidatos = append(candidatos, lista...)
	}
	if *url == "" || flagInformada("servidores") {
		candidatos = append(candidatos, strings.Split(*servidores, ",")...)
	}

	// 2) Mini-CDN: escolhe o servidor com menor RTT
	servidor, err := escolherServidor(candidatos)
	if err != nil {
		log.Fatal(err)
	}

	conn, err := net.ListenUDP("udp", nil) // porta local qualquer
	if err != nil {
		log.Fatal(err)
	}
	defer func() { conn.Close() }()     // func: fecha o conn atual, mesmo depois de "migrar"
	conn.SetReadBuffer(4 * 1024 * 1024) // evita descarte de pacotes em rajadas

	// 3) Login: pede a senha (até 3 tentativas)
	if err := login(conn, servidor, *senhaFlag, entrada); err != nil {
		log.Fatal(err)
	}
	fmt.Println("Conectado em", servidor, "- digite help para ver os comandos")

	// 4) Prompt de comandos
	for {
		fmt.Printf("%s> ", servidor)
		if !entrada.Scan() {
			fmt.Println()
			return
		}
		partes := strings.Fields(entrada.Text())
		if len(partes) == 0 {
			continue
		}
		arg := strings.Join(partes[1:], " ")

		switch partes[0] {
		case "ls", "lista":
			resp, err := requisicao(conn, servidor, protocolo.Pacote{Tipo: protocolo.TipoLista})
			if err != nil {
				fmt.Println("erro:", err)
				continue
			}
			fmt.Print(string(resp.Dados))

		case "download", "baixar":
			if err := baixar(conn, servidor, arg, *pasta); err != nil {
				fmt.Println("erro:", err)
			}

		case "upload", "enviar":
			if err := enviar(conn, servidor, arg); err != nil {
				fmt.Println("erro:", err)
			}

		case "migrar":
			// Abre um socket novo (porta nova) e fecha o antigo: para o servidor
			// é como se o cliente tivesse trocado de rede. Como ele nos reconhece
			// pelo Connection ID, o login continua valendo.
			novo, err := net.ListenUDP("udp", nil)
			if err != nil {
				fmt.Println("erro:", err)
				continue
			}
			novo.SetReadBuffer(4 * 1024 * 1024)
			fmt.Printf("Porta local trocada: %s -> %s (Connection ID %08x continua o mesmo)\n",
				conn.LocalAddr(), novo.LocalAddr(), protocolo.MeuID)
			conn.Close()
			conn = novo

		case "help", "ajuda":
			fmt.Println(ajuda)

		case "exit", "sair", "quit":
			return

		default:
			fmt.Println("comando desconhecido:", partes[0], "(digite help)")
		}
	}
}

// login autentica no servidor. Se a senha veio pela flag -senha, tenta só uma vez;
// senão pergunta a senha até 3 vezes.
func login(conn *net.UDPConn, servidor *net.UDPAddr, senha string, entrada *bufio.Scanner) error {
	tentativas := 3
	if senha != "" {
		tentativas = 1
	}
	for i := 1; i <= tentativas; i++ {
		if senha == "" || i > 1 {
			senha = lerSenha(entrada)
		}
		resp, err := requisicao(conn, servidor, protocolo.Pacote{Tipo: protocolo.TipoLogin, Dados: []byte(senha)})
		if resp.Tipo == protocolo.TipoLoginOK {
			protocolo.MeuID = resp.ConexaoID // vai em todo pacote daqui para frente
			fmt.Printf("Connection ID: %08x\n", protocolo.MeuID)
			return nil
		}
		if resp.Tipo != protocolo.TipoErro {
			return fmt.Errorf("erro no login: %v", err) // falha de comunicação: não adianta repetir
		}
		fmt.Println(err) // ex.: "servidor: senha incorreta"
	}
	return errors.New("login recusado")
}

// lerSenha pede a senha sem mostrar o que é digitado.
// Se a entrada não for um terminal (ex.: script), lê uma linha normal.
func lerSenha(entrada *bufio.Scanner) string {
	fmt.Print("Senha: ")
	if term.IsTerminal(int(os.Stdin.Fd())) {
		b, _ := term.ReadPassword(int(os.Stdin.Fd()))
		fmt.Println()
		return string(b)
	}
	entrada.Scan()
	return entrada.Text()
}

// baixar pede um arquivo ao servidor e salva na pasta de downloads.
func baixar(conn *net.UDPConn, servidor *net.UDPAddr, nome, pasta string) error {
	if nome == "" {
		return errors.New("informe o nome do arquivo")
	}
	inicio := time.Now()
	pedido := protocolo.Pacote{Tipo: protocolo.TipoGet, Dados: []byte(nome)}
	conteudo, err := protocolo.ReceberArquivo(conn, servidor, protocolo.MeuID, &pedido)
	if err != nil {
		return err
	}
	os.MkdirAll(pasta, 0755)
	destino := filepath.Join(pasta, filepath.Base(nome))
	if err := os.WriteFile(destino, conteudo, 0644); err != nil {
		return err
	}
	fmt.Printf("Arquivo salvo em %s (%d bytes, %.1fs)\n", destino, len(conteudo), time.Since(inicio).Seconds())
	return nil
}

// enviar faz o upload de um arquivo local para o servidor.
func enviar(conn *net.UDPConn, servidor *net.UDPAddr, caminho string) error {
	conteudo, err := os.ReadFile(caminho)
	if err != nil {
		return err
	}
	// avisa o servidor e espera o "ok" antes de mandar os dados
	resp, err := requisicao(conn, servidor, protocolo.Pacote{Tipo: protocolo.TipoPut, Dados: []byte(filepath.Base(caminho))})
	if err != nil {
		return err
	}
	if resp.Tipo != protocolo.TipoResposta {
		return errors.New("servidor recusou o upload")
	}
	_, err = protocolo.EnviarArquivo(conn, servidor, protocolo.MeuID, conteudo)
	return err
}

// requisicao envia um pedido e espera a resposta.
// Se a resposta não chegar em 1 segundo, tenta de novo (até 5 vezes).
func requisicao(conn *net.UDPConn, servidor *net.UDPAddr, pedido protocolo.Pacote) (protocolo.Pacote, error) {
	for tentativa := 1; tentativa <= 5; tentativa++ {
		protocolo.Enviar(conn, servidor, pedido)
		limite := time.Now().Add(time.Second)

		for time.Now().Before(limite) {
			p, de, err := protocolo.Ler(conn, time.Until(limite))
			if err != nil {
				if errors.Is(err, protocolo.ErrCorrompido) {
					fmt.Println("aviso:", err)
				}
				continue
			}
			if !protocolo.MesmoEndereco(de, servidor) {
				continue
			}
			switch p.Tipo {
			case protocolo.TipoErro:
				return p, errors.New("servidor: " + string(p.Dados))
			case protocolo.TipoResposta, protocolo.TipoLoginOK:
				return p, nil
			}
			// outros tipos (ACK/DADOS atrasados) são ignorados
		}
		fmt.Printf("sem resposta, tentando de novo (%d/5)...\n", tentativa)
	}
	return protocolo.Pacote{}, errors.New("falha de comunicação: servidor não respondeu")
}

// buscarServidores consulta o DNS e devolve um "ip:porta" para cada IP do nome.
//
// Um nome DNS pode ter vários registros A/AAAA, um para cada servidor.
// É assim que as CDNs fazem o mapeamento: o DNS diz quais réplicas existem
// e o cliente (aqui, pelo RTT) escolhe a melhor.
//
// Aceita "nome", "nome:porta" ou até "http://nome/..." (usa só o nome).
func buscarServidores(nome string, porta int) ([]string, error) {
	// tira "http://" e o caminho, se vierem
	if i := strings.Index(nome, "://"); i >= 0 {
		nome = nome[i+3:]
	}
	nome, _, _ = strings.Cut(nome, "/")

	// porta: a do nome (nome:porta) ou a da flag -porta
	host, portaTxt, err := net.SplitHostPort(nome)
	if err != nil {
		host, portaTxt = nome, strconv.Itoa(porta)
	}

	ips, err := net.LookupHost(host) // consulta DNS (registros A e AAAA)
	if err != nil {
		return nil, fmt.Errorf("falha na consulta DNS de %s: %v", host, err)
	}

	var lista []string
	for _, ip := range ips {
		lista = append(lista, net.JoinHostPort(ip, portaTxt))
	}
	fmt.Printf("DNS %s -> %s\n", host, strings.Join(ips, ", "))
	return lista, nil
}

// flagInformada diz se o usuário passou a flag na linha de comando.
func flagInformada(nome string) bool {
	informada := false
	flag.Visit(func(f *flag.Flag) {
		if f.Name == nome {
			informada = true
		}
	})
	return informada
}

// escolherServidor mede o RTT de cada servidor e devolve o mais rápido.
// É a mesma ideia do mapeamento de uma CDN: mandar o cliente para a réplica mais próxima.
func escolherServidor(lista []string) (*net.UDPAddr, error) {
	var melhor *net.UDPAddr
	var melhorRTT time.Duration

	for _, s := range lista {
		endereco, err := net.ResolveUDPAddr("udp", strings.TrimSpace(s))
		if err != nil {
			fmt.Printf("  %-22s endereço inválido\n", s)
			continue
		}
		rtt, err := medirRTT(endereco)
		if err != nil {
			fmt.Printf("  %-22s sem resposta\n", endereco)
			continue
		}
		fmt.Printf("  %-22s RTT = %v\n", endereco, rtt.Round(time.Microsecond))
		if melhor == nil || rtt < melhorRTT {
			melhor, melhorRTT = endereco, rtt
		}
	}
	if melhor == nil {
		return nil, errors.New("nenhum servidor respondeu")
	}
	fmt.Printf("Servidor escolhido: %s (menor RTT: %v)\n", melhor, melhorRTT.Round(time.Microsecond))
	return melhor, nil
}

// medirRTT envia 3 PINGs e devolve a média do tempo até o PONG chegar.
func medirRTT(servidor *net.UDPAddr) (time.Duration, error) {
	conn, err := net.ListenUDP("udp", nil)
	if err != nil {
		return 0, err
	}
	defer conn.Close()

	var soma time.Duration
	respostas := 0
	for i := 0; i < 3; i++ {
		inicio := time.Now()
		protocolo.Enviar(conn, servidor, protocolo.Pacote{Tipo: protocolo.TipoPing})
		p, _, err := protocolo.Ler(conn, time.Second)
		if err == nil && p.Tipo == protocolo.TipoPong {
			soma += time.Since(inicio)
			respostas++
		}
	}
	if respostas == 0 {
		return 0, errors.New("sem resposta")
	}
	return soma / time.Duration(respostas), nil
}
