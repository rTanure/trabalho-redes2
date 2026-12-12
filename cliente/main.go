// Cliente de arquivos sobre UDP.
//
// Uso: go run ./cliente -servidores 127.0.0.1:9000,192.168.0.20:9000 -senha redes
//
// Se mais de um servidor for informado, o cliente mede o RTT de cada um
// e conecta no mais rápido (mini-CDN).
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
	"strings"
	"time"

	"udpft/protocolo"
)

func main() {
	servidores := flag.String("servidores", "127.0.0.1:9000", "lista de servidores separados por vírgula")
	senha := flag.String("senha", "redes", "senha do servidor")
	pasta := flag.String("pasta", "downloads", "pasta onde salvar os downloads")
	flag.IntVar(&protocolo.Janela, "janela", 64, "tamanho da janela de envio (pacotes)")
	flag.Parse()

	// 1) Mini-CDN: escolhe o servidor com menor RTT
	servidor, err := escolherServidor(strings.Split(*servidores, ","))
	if err != nil {
		log.Fatal(err)
	}

	conn, err := net.ListenUDP("udp", nil) // porta local qualquer
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	conn.SetReadBuffer(4 * 1024 * 1024) // evita descarte de pacotes em rajadas

	// 2) Login
	resp, err := requisicao(conn, servidor, protocolo.Pacote{Tipo: protocolo.TipoLogin, Dados: []byte(*senha)})
	if err != nil {
		log.Fatal("erro no login: ", err)
	}
	if resp.Tipo != protocolo.TipoLoginOK {
		log.Fatal("login recusado")
	}
	fmt.Println("Conectado e autenticado em", servidor)

	// 3) Menu de comandos
	fmt.Println("Comandos: lista | baixar <nome> | enviar <caminho> | sair")
	entrada := bufio.NewScanner(os.Stdin)
	for {
		fmt.Print("> ")
		if !entrada.Scan() {
			return
		}
		partes := strings.Fields(entrada.Text())
		if len(partes) == 0 {
			continue
		}
		arg := strings.Join(partes[1:], " ")

		switch partes[0] {
		case "lista":
			resp, err := requisicao(conn, servidor, protocolo.Pacote{Tipo: protocolo.TipoLista})
			if err != nil {
				fmt.Println("erro:", err)
				continue
			}
			fmt.Print(string(resp.Dados))

		case "baixar":
			if err := baixar(conn, servidor, arg, *pasta); err != nil {
				fmt.Println("erro:", err)
			}

		case "enviar":
			if err := enviar(conn, servidor, arg); err != nil {
				fmt.Println("erro:", err)
			}

		case "sair":
			return

		default:
			fmt.Println("comando desconhecido")
		}
	}
}

// baixar pede um arquivo ao servidor e salva na pasta de downloads.
func baixar(conn *net.UDPConn, servidor *net.UDPAddr, nome, pasta string) error {
	if nome == "" {
		return errors.New("informe o nome do arquivo")
	}
	inicio := time.Now()
	pedido := protocolo.Pacote{Tipo: protocolo.TipoGet, Dados: []byte(nome)}
	conteudo, err := protocolo.ReceberArquivo(conn, servidor, &pedido)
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
	return protocolo.EnviarArquivo(conn, servidor, conteudo)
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
