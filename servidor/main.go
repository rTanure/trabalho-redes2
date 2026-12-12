// Servidor de arquivos sobre UDP.
//
// Uso: go run ./servidor -porta 9000 -senha redes -pasta arquivos
package main

import (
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

var (
	senha string
	pasta string
	// clientes que já fizeram login (chave = "ip:porta")
	autenticados = map[string]bool{}

	// configuração da simulação de rede (vai também para o CSV)
	perda      = flag.Float64("perda", 0, "perda simulada (0 a 1), aplicada na entrada e na saída")
	rtt        = flag.Duration("rtt", 0, "RTT extra simulado (ex.: 100ms), metade em cada sentido")
	jitter     = flag.Duration("jitter", 0, "variação aleatória do atraso (ex.: 10ms)")
	arquivoCSV = flag.String("csv", "", "arquivo CSV onde salvar as medidas de cada download")
)

func main() {
	porta := flag.Int("porta", 9000, "porta UDP do servidor")
	flag.StringVar(&senha, "senha", "redes", "senha exigida dos clientes")
	flag.StringVar(&pasta, "pasta", "arquivos", "pasta com os arquivos disponíveis")
	flag.IntVar(&protocolo.Janela, "janela", 64, "tamanho da janela de envio (pacotes)")
	flag.Parse()

	os.MkdirAll(pasta, 0755)

	conn, err := net.ListenUDP("udp", &net.UDPAddr{Port: *porta})
	if err != nil {
		log.Fatal("erro ao abrir a porta: ", err)
	}
	defer conn.Close()
	// buffer maior no socket: sem isso o kernel descarta pacotes quando
	// chega uma rajada da janela inteira de uma vez
	conn.SetReadBuffer(4 * 1024 * 1024)
	// simulação de rede ruim (só no servidor), usada nos testes
	protocolo.IniciarEmulador(conn, *perda, *rtt, *jitter)
	log.Printf("Servidor ouvindo na porta %d, pasta %q", *porta, pasta)

	for {
		// espera (1 hora por vez) um pedido de algum cliente
		p, cliente, err := protocolo.Ler(conn, time.Hour)
		if err != nil {
			if !protocolo.EhTimeout(err) {
				log.Println("erro ao ler pacote:", err)
			}
			continue
		}
		tratarPedido(conn, cliente, p)
	}
}

func tratarPedido(conn *net.UDPConn, cliente *net.UDPAddr, p protocolo.Pacote) {
	responderErro := func(msg string) {
		log.Printf("[%s] erro: %s", cliente, msg)
		protocolo.Enviar(conn, cliente, protocolo.Pacote{Tipo: protocolo.TipoErro, Dados: []byte(msg)})
	}

	// PING e LOGIN não precisam de autenticação
	switch p.Tipo {
	case protocolo.TipoPing:
		protocolo.Enviar(conn, cliente, protocolo.Pacote{Tipo: protocolo.TipoPong})
		return
	case protocolo.TipoLogin:
		if string(p.Dados) != senha {
			responderErro("senha incorreta")
			return
		}
		autenticados[cliente.String()] = true
		log.Printf("[%s] login OK", cliente)
		protocolo.Enviar(conn, cliente, protocolo.Pacote{Tipo: protocolo.TipoLoginOK})
		return
	case protocolo.TipoDados, protocolo.TipoAck:
		return // restos de uma transferência que já acabou
	}

	if !autenticados[cliente.String()] {
		responderErro("não autenticado: faça login primeiro")
		return
	}

	switch p.Tipo {
	case protocolo.TipoLista:
		protocolo.Enviar(conn, cliente, protocolo.Pacote{Tipo: protocolo.TipoResposta, Dados: []byte(listarArquivos())})

	case protocolo.TipoGet:
		nome := filepath.Base(string(p.Dados)) // Base evita acessar "../" fora da pasta
		conteudo, err := os.ReadFile(filepath.Join(pasta, nome))
		if err != nil {
			responderErro("arquivo não encontrado: " + nome)
			return
		}
		log.Printf("[%s] download de %s (%d bytes)", cliente, nome, len(conteudo))
		protocolo.ZerarContadoresEmulador()
		r, err := protocolo.EnviarArquivo(conn, cliente, conteudo)
		if err != nil {
			log.Printf("[%s] download falhou: %v", cliente, err)
			return
		}
		salvarCSV(nome, r)

	case protocolo.TipoPut:
		nome := filepath.Base(string(p.Dados))
		log.Printf("[%s] upload de %s", cliente, nome)
		ok := protocolo.Pacote{Tipo: protocolo.TipoResposta, Dados: []byte("ok")}
		conteudo, err := protocolo.ReceberArquivo(conn, cliente, &ok)
		if err != nil {
			log.Printf("[%s] upload falhou: %v", cliente, err)
			return
		}
		if err := os.WriteFile(filepath.Join(pasta, nome), conteudo, 0644); err != nil {
			log.Printf("erro ao salvar %s: %v", nome, err)
			return
		}
		log.Printf("[%s] upload de %s concluído (%d bytes)", cliente, nome, len(conteudo))

	default:
		responderErro(fmt.Sprintf("tipo de mensagem desconhecido: %d", p.Tipo))
	}
}

// salvarCSV acrescenta uma linha com as medidas do download no arquivo -csv.
func salvarCSV(nome string, r protocolo.Resultado) {
	if *arquivoCSV == "" {
		return
	}
	_, jaExiste := os.Stat(*arquivoCSV)
	f, err := os.OpenFile(*arquivoCSV, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		log.Println("erro ao abrir o CSV:", err)
		return
	}
	defer f.Close()

	if jaExiste != nil { // arquivo novo: escreve o cabeçalho
		fmt.Fprintln(f, "arquivo,bytes,janela,rtt_config_ms,perda_config_pct,jitter_config_ms,"+
			"segundos,vazao_MBps,pacotes_enviados,retransmissoes,taxa_perda_pct,"+
			"rtt_medio_ms,rtt_min_ms,rtt_max_ms,perda_real_saida_pct,perda_real_entrada_pct,sha256")
	}
	saida, entrada := protocolo.PerdaRealEmulador()
	ms := func(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
	fmt.Fprintf(f, "%s,%d,%d,%.0f,%.1f,%.0f,%.3f,%.3f,%d,%d,%.3f,%.2f,%.2f,%.2f,%.3f,%.3f,%s\n",
		nome, r.Bytes, protocolo.Janela, ms(*rtt), *perda*100, ms(*jitter),
		r.Duracao.Seconds(), r.Vazao(), r.Enviados, r.Retransmissoes, r.TaxaPerda(),
		ms(r.RTTMedio), ms(r.RTTMin), ms(r.RTTMax), saida, entrada, r.Hash)
}

// listarArquivos devolve um texto com "nome (tamanho)" de cada arquivo da pasta.
func listarArquivos() string {
	entradas, err := os.ReadDir(pasta)
	if err != nil {
		return "erro ao ler a pasta"
	}
	var sb strings.Builder
	for _, e := range entradas {
		info, err := e.Info()
		if err != nil || e.IsDir() {
			continue
		}
		linha := fmt.Sprintf("%s (%d bytes)\n", e.Name(), info.Size())
		if sb.Len()+len(linha) > protocolo.MSS {
			break // a lista precisa caber em um pacote
		}
		sb.WriteString(linha)
	}
	if sb.Len() == 0 {
		return "(nenhum arquivo)\n"
	}
	return sb.String()
}
