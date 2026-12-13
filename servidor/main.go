// Servidor de arquivos sobre UDP.
//
// Uso: go run ./servidor -porta 9000 -senha redes -pasta arquivos
package main

import (
	"flag"
	"fmt"
	"log"
	"math/rand"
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
	// clientes que já fizeram login: Connection ID -> último endereço visto.
	// O cliente é identificado pelo ID, não pelo "ip:porta", então ele pode
	// trocar de porta ou de IP (NAT, Wi-Fi -> 4G) sem perder o login.
	autenticados = map[uint32]string{}

	// configuração da simulação de rede (vai também para o CSV)
	perda      = flag.Float64("perda", 0, "perda simulada (0 a 1), aplicada na entrada e na saída")
	rtt        = flag.Duration("rtt", 0, "RTT extra simulado (ex.: 100ms), metade em cada sentido")
	jitter     = flag.Duration("jitter", 0, "variação aleatória do atraso (ex.: 10ms)")
	arquivoCSV = flag.String("csv", "", "arquivo CSV onde salvar as medidas de cada download")
	web        = flag.String("web", "", "endereço do dashboard web (ex.: :8080); vazio = desligado")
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
	if *web != "" {
		iniciarDashboard(*web, *porta) // ponto extra: página com as métricas
	}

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
	// toda resposta leva o Connection ID de quem perguntou
	responder := func(r protocolo.Pacote) {
		r.ConexaoID = p.ConexaoID
		protocolo.Enviar(conn, cliente, r)
	}
	responderErro := func(msg string) {
		log.Printf("[%s] erro: %s", cliente, msg)
		responder(protocolo.Pacote{Tipo: protocolo.TipoErro, Dados: []byte(msg)})
	}

	// PING e LOGIN não precisam de autenticação
	switch p.Tipo {
	case protocolo.TipoPing:
		responder(protocolo.Pacote{Tipo: protocolo.TipoPong, Seq: p.Seq})
		return
	case protocolo.TipoLogin:
		if string(p.Dados) != senha {
			responderErro("senha incorreta")
			return
		}
		// cliente é identificado por um Connection ID sorteado (0 = "sem ID")
		id := rand.Uint32()
		for _, existe := autenticados[id]; id == 0 || existe; _, existe = autenticados[id] {
			id = rand.Uint32()
		}
		autenticados[id] = cliente.String()
		log.Printf("[%s] login OK, Connection ID %08x", cliente, id)
		atualizarClientes()
		protocolo.Enviar(conn, cliente, protocolo.Pacote{Tipo: protocolo.TipoLoginOK, ConexaoID: id})
		return
	case protocolo.TipoDados, protocolo.TipoAck:
		return // restos de uma transferência que já acabou
	}

	endereco, ok := autenticados[p.ConexaoID]
	if !ok {
		responderErro("não autenticado: faça login primeiro")
		return
	}
	// mesmo ID vindo de outro endereço: o cliente migrou (trocou de porta/IP)
	if endereco != cliente.String() {
		log.Printf("[%08x] cliente migrou: %s -> %s", p.ConexaoID, endereco, cliente)
		autenticados[p.ConexaoID] = cliente.String()
		atualizarClientes()
	}

	switch p.Tipo {
	case protocolo.TipoLista:
		responder(protocolo.Pacote{Tipo: protocolo.TipoResposta, Dados: []byte(listarArquivos())})

	case protocolo.TipoGet:
		nome := filepath.Base(string(p.Dados)) // Base evita acessar "../" fora da pasta
		conteudo, err := os.ReadFile(filepath.Join(pasta, nome))
		if err != nil {
			responderErro("arquivo não encontrado: " + nome)
			return
		}
		log.Printf("[%s] download de %s (%d bytes)", cliente, nome, len(conteudo))
		protocolo.ZerarContadoresEmulador()
		comecarTransferencia("download", nome, p.ConexaoID, len(conteudo))
		r, err := protocolo.EnviarArquivo(conn, cliente, p.ConexaoID, conteudo)
		terminarTransferencia(err)
		if err != nil {
			log.Printf("[%s] download falhou: %v", cliente, err)
			return
		}
		log.Printf("[%s] download concluído: %d bytes em %.2fs (%.2f MB/s) | pacotes: %d | retransmissões: %d (%.2f%%) | RTT médio: %v (mín %v, máx %v)",
			cliente, r.Bytes, r.Duracao.Seconds(), r.Vazao(), r.Enviados, r.Retransmissoes, r.TaxaPerda(),
			r.RTTMedio.Round(time.Millisecond), r.RTTMin.Round(time.Millisecond), r.RTTMax.Round(time.Millisecond))
		salvarCSV(nome, r)

	case protocolo.TipoPut:
		nome := filepath.Base(string(p.Dados))
		log.Printf("[%s] upload de %s", cliente, nome)
		ok := protocolo.Pacote{Tipo: protocolo.TipoResposta, ConexaoID: p.ConexaoID, Dados: []byte("ok")}
		protocolo.ZerarContadoresEmulador()
		comecarTransferencia("upload", nome, p.ConexaoID, 0)
		conteudo, err := protocolo.ReceberArquivo(conn, cliente, p.ConexaoID, &ok)
		terminarTransferencia(err)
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
