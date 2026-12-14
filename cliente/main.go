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
  log [on|off]          liga/desliga os detalhes (métricas, hashes, RTT dos pedidos)
  help                  mostra esta ajuda
  exit                  sai
(também aceita: lista, baixar, enviar, ajuda, sair)`

func main() {
	servidores := flag.String("servidores", "127.0.0.1:9000", "lista de servidores separados por vírgula")
	url := flag.String("url", "", "nome DNS dos servidores (ex.: servidores.grupo.com); consulta o SRV _rft._udp.<nome> ou, sem ele, os IPs (A/AAAA) do nome")
	porta := flag.Int("porta", 9000, "porta UDP usada quando o DNS não tem registro SRV")
	senhaFlag := flag.String("senha", "", "senha (se não informar, o cliente pergunta)")
	pasta := flag.String("pasta", "downloads", "pasta onde salvar os downloads")
	flag.IntVar(&protocolo.Janela, "janela", 64, "tamanho da janela de envio (pacotes)")
	flag.BoolVar(&logs, "log", true, "mostrar detalhes (métricas, hashes, RTT dos pedidos); -log=false desliga")
	flag.Parse()
	protocolo.Detalhes = logs

	entrada := bufio.NewScanner(os.Stdin)
	protocolo.AoProgredir = mostrarProgresso // barra de progresso nas transferências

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

		case "log", "logs":
			switch arg {
			case "on":
				logs = true
			case "off":
				logs = false
			case "":
				logs = !logs // sem argumento: inverte
			default:
				fmt.Println("uso: log [on|off]")
				continue
			}
			protocolo.Detalhes = logs
			if logs {
				fmt.Println("logs ligados")
			} else {
				fmt.Println("logs desligados (use \"log on\" para ver as métricas de novo)")
			}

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
			if logs {
				fmt.Printf("Connection ID: %08x\n", protocolo.MeuID)
			}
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
	terminarBarra()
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
	r, err := protocolo.EnviarArquivo(conn, servidor, protocolo.MeuID, conteudo)
	terminarBarra()
	if err != nil {
		return err
	}
	if logs {
		fmt.Printf("Upload concluído. SHA-256 enviado: %s\n", r.Hash)
	} else {
		fmt.Println("Upload concluído.")
	}
	return nil
}

// desenhando diz se a barra de progresso está na tela (para redesenhar por cima).
var desenhando bool

// logs liga os detalhes na tela (comando "log" ou flag -log).
// Desligado, a transferência mostra só a barra, sem as linhas de métricas.
var logs = true

// mostrarProgresso desenha a barra e as métricas da transferência:
//
//	[██████████░░░░░░░░░░]  50.0%  15.0/30.0 MB  3.2s
//	Vazão 4.70 MB/s | RTT 42ms (mín 40ms, médio 42ms, máx 47ms)
//	Pacotes 11000 | retransmissões 540 (4.91%) | em voo 256
//
// É chamada pelo protocolo a cada 200ms. No terminal ela volta o cursor
// 2 linhas e redesenha; fora do terminal (pipe/arquivo) mostra só o final.
func mostrarProgresso(p protocolo.Progresso) {
	terminal := term.IsTerminal(int(os.Stdout.Fd()))
	if !terminal && !p.Fim {
		return
	}
	limpa := "" // código ANSI que apaga o resto da linha
	if terminal {
		limpa = "\033[K"
		if desenhando && logs {
			fmt.Print("\033[2A\r") // sobe 2 linhas para redesenhar
		} else if desenhando {
			fmt.Print("\r") // só a barra: volta ao começo da linha
		}
	}

	fracao := 1.0
	if p.Total > 0 {
		fracao = float64(p.Feito) / float64(p.Total)
	}
	const largura = 30
	cheio := int(fracao * largura)
	barra := strings.Repeat("█", cheio) + strings.Repeat("░", largura-cheio)

	vazao := float64(p.Feito) / p.Tempo.Seconds() / 1e6 // MB/s
	perda := 0.0
	if p.Pacotes > 0 {
		perda = 100 * float64(p.Retransmissoes) / float64(p.Pacotes)
	}
	ms := func(d time.Duration) time.Duration { return d.Round(100 * time.Microsecond) }

	retrans, janela := "retransmissões", "em voo"
	if p.Recebendo {
		retrans, janela = "retransmissões recebidas", "fora de ordem"
	}

	fmt.Printf("%s[%s] %5.1f%%  %.1f/%.1f MB  %.1fs", limpa, barra, 100*fracao,
		float64(p.Feito)/1e6, float64(p.Total)/1e6, p.Tempo.Seconds())
	desenhando = true
	if !logs { // logs desligados: só a barra
		if p.Fim {
			terminarBarra()
		}
		return
	}
	fmt.Println()
	rtt := "medindo..." // ainda não chegou nenhuma amostra
	if p.RTT > 0 {
		rtt = fmt.Sprintf("%v (mín %v, médio %v, máx %v)", ms(p.RTT), ms(p.RTTMin), ms(p.RTTMedio), ms(p.RTTMax))
	}
	fmt.Printf("%sVazão %.2f MB/s | RTT %s\n", limpa, vazao, rtt)
	fmt.Printf("%sPacotes %d | %s %d (%.2f%%) | %s %d", limpa,
		p.Pacotes, retrans, p.Retransmissoes, perda, janela, p.Janela)
	desenhando = true
	if p.Fim {
		terminarBarra()
	}
}

// terminarBarra pula a linha depois da barra (se ela estiver na tela).
func terminarBarra() {
	if desenhando {
		fmt.Println()
		desenhando = false
	}
}

// requisicao envia um pedido e espera a resposta.
// Se a resposta não chegar em 1 segundo, tenta de novo (até 5 vezes).
func requisicao(conn *net.UDPConn, servidor *net.UDPAddr, pedido protocolo.Pacote) (protocolo.Pacote, error) {
	for tentativa := 1; tentativa <= 5; tentativa++ {
		protocolo.Enviar(conn, servidor, pedido)
		enviadoEm := time.Now()
		limite := enviadoEm.Add(time.Second)

		for time.Now().Before(limite) {
			p, de, err := protocolo.Ler(conn, time.Until(limite))
			if err != nil {
				if errors.Is(err, protocolo.ErrCorrompido) && logs {
					fmt.Println("aviso:", err)
				}
				continue
			}
			if !protocolo.MesmoEndereco(de, servidor) {
				continue
			}
			switch p.Tipo {
			case protocolo.TipoErro, protocolo.TipoResposta, protocolo.TipoLoginOK:
				// métrica: tempo de ida e volta do pedido (e quantas tentativas)
				if logs {
					fmt.Printf("(resposta em %v, tentativa %d/5)\n", time.Since(enviadoEm).Round(10*time.Microsecond), tentativa)
				}
				if p.Tipo == protocolo.TipoErro {
					return p, errors.New("servidor: " + string(p.Dados))
				}
				return p, nil
			}
			// outros tipos (ACK/DADOS atrasados) são ignorados
		}
		fmt.Printf("sem resposta, tentando de novo (%d/5)...\n", tentativa)
	}
	return protocolo.Pacote{}, errors.New("falha de comunicação: servidor não respondeu")
}

// buscarServidores consulta o DNS e devolve um "ip:porta" para cada servidor.
// Primeiro tenta o registro SRV _rft._udp.<nome> (que já traz a porta);
// se não existir, usa os registros A/AAAA do nome com a porta da flag.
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

	// 1º tenta o registro SRV (_rft._udp.nome): ele traz o servidor E a porta,
	// então cada servidor pode usar uma porta diferente.
	_, registros, err := net.LookupSRV("rft", "udp", host)
	if err == nil && len(registros) > 0 {
		var lista []string
		for _, r := range registros {
			alvo := strings.TrimSuffix(r.Target, ".")
			ips, err := net.LookupHost(alvo) // o alvo do SRV é um nome; resolve o IP dele
			if err != nil {
				fmt.Printf("DNS SRV: não achei o IP de %s: %v\n", alvo, err)
				continue
			}
			for _, ip := range ips {
				lista = append(lista, net.JoinHostPort(ip, strconv.Itoa(int(r.Port))))
			}
			fmt.Printf("DNS SRV _rft._udp.%s -> %s porta %d (prioridade %d, peso %d) = %s\n",
				host, alvo, r.Port, r.Priority, r.Weight, strings.Join(ips, ", "))
		}
		if len(lista) > 0 {
			return lista, nil
		}
	}

	// sem SRV: usa os registros A e AAAA do nome, todos com a mesma porta
	ips, err := net.LookupHost(host)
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
		rtt, minimo, maximo, respostas := medirRTT(endereco)
		if respostas == 0 {
			fmt.Printf("  %-22s sem resposta (3 pings perdidos)\n", endereco)
			continue
		}
		if logs {
			fmt.Printf("  %-22s RTT = %v (mín %v, máx %v) | %d/3 respostas, perda %.0f%%\n", endereco,
				rtt.Round(time.Microsecond), minimo.Round(time.Microsecond), maximo.Round(time.Microsecond),
				respostas, 100*float64(3-respostas)/3)
		}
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

// medirRTT envia 3 PINGs e devolve o RTT médio, mínimo e máximo
// e quantos PONGs voltaram (respostas = 0: servidor fora do ar).
func medirRTT(servidor *net.UDPAddr) (media, minimo, maximo time.Duration, respostas int) {
	conn, err := net.ListenUDP("udp", nil)
	if err != nil {
		return 0, 0, 0, 0
	}
	defer conn.Close()

	var soma time.Duration
	for i := 0; i < 3; i++ {
		inicio := time.Now()
		protocolo.Enviar(conn, servidor, protocolo.Pacote{Tipo: protocolo.TipoPing})
		p, _, err := protocolo.Ler(conn, time.Second)
		if err == nil && p.Tipo == protocolo.TipoPong {
			amostra := time.Since(inicio)
			soma += amostra
			if respostas == 0 || amostra < minimo {
				minimo = amostra
			}
			maximo = max(maximo, amostra)
			respostas++
		}
	}
	if respostas == 0 {
		return 0, 0, 0, 0
	}
	return soma / time.Duration(respostas), minimo, maximo, respostas
}
