package protocolo

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"net"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	TempoMaxSemResposta = 10 * time.Second // depois disso consideramos que a conexão caiu
	JanelaRecepcao      = 1024             // quantos pacotes o receptor aceita guardar
	MaxBlocosSack       = 100              // máximo de blocos SACK em um ACK (100*8 = 800 bytes)
	RetransRapida       = 3                // pacotes SACKados acima de um buraco para considerá-lo perdido
)

// Janela é o tamanho da janela de envio (em pacotes). Pode ser mudada por flag.
var Janela = 64

// Detalhes liga as mensagens extras (hashes, migração, avisos).
// O cliente desliga com o comando "log off"; o servidor deixa sempre ligado.
var Detalhes = true

// segmento guarda o estado de cada pacote de dados no emissor.
type segmento struct {
	dados     []byte
	enviadoEm time.Time
	retrans   bool // já foi retransmitido? (não usamos ele para medir RTT)
	sackado   bool // o receptor avisou (via SACK) que já tem esse pacote
}

// Resultado guarda as medidas de uma transferência (lado do emissor).
type Resultado struct {
	Bytes          int
	Duracao        time.Duration
	Enviados       int           // pacotes de dados enviados (incluindo retransmissões)
	Retransmissoes int           // quantos desses foram retransmissões
	RTTMedio       time.Duration // média das amostras de RTT
	RTTMin         time.Duration
	RTTMax         time.Duration
	Hash           string // SHA-256 do arquivo enviado
}

// Vazao devolve o throughput em MB/s (1 MB = 10^6 bytes).
func (r Resultado) Vazao() float64 {
	return float64(r.Bytes) / r.Duracao.Seconds() / 1e6
}

// TaxaPerda estima a perda: retransmissões / pacotes enviados (em %).
func (r Resultado) TaxaPerda() float64 {
	if r.Enviados == 0 {
		return 0
	}
	return 100 * float64(r.Retransmissoes) / float64(r.Enviados)
}

// Progresso é o retrato de uma transferência em andamento.
type Progresso struct {
	Recebendo      bool          // true = somos o receptor (download no cliente)
	Feito, Total   int           // bytes confirmados (emissor) ou entregues em ordem (receptor)
	Tempo          time.Duration // desde o início
	Pacotes        int           // pacotes de dados enviados (emissor) ou recebidos (receptor)
	Retransmissoes int           // enviadas (emissor) ou recebidas (receptor)
	RTT            time.Duration // RTT mais recente
	RTTMin, RTTMax time.Duration
	RTTMedio       time.Duration
	Janela         int  // pacotes em voo (emissor) ou guardados fora de ordem (receptor)
	Fim            bool // última chamada: a transferência terminou
}

// AoProgredir, se não for nil, é chamada a cada 200ms durante uma transferência
// e uma última vez no fim (Fim = true). O cliente usa para desenhar a barra
// de progresso com as métricas; o servidor deixa nil.
var AoProgredir func(Progresso)

// EnviarArquivo envia o conteúdo para o destino usando janela deslizante com SACK.
//
// O segmento 0 leva os metadados: "tamanho\nhash-sha256".
// Os segmentos 1..N levam o arquivo em pedaços de MSS bytes.
//
// id é o Connection ID da conversa: o outro lado é reconhecido por ele,
// não pelo endereço. Se o endereço mudar (NAT, troca de rede), seguimos o novo.
func EnviarArquivo(conn *net.UDPConn, destino *net.UDPAddr, id uint32, conteudo []byte) (Resultado, error) {
	var r Resultado
	hash := sha256.Sum256(conteudo)
	meta := fmt.Sprintf("%d\n%x", len(conteudo), hash)

	segs := []*segmento{{dados: []byte(meta)}}
	for i := 0; i < len(conteudo); i += MSS {
		fim := min(i+MSS, len(conteudo))
		segs = append(segs, &segmento{dados: conteudo[i:fim]})
	}
	total := uint32(len(segs))

	var base uint32    // primeiro pacote ainda não confirmado
	var proximo uint32 // próximo pacote novo a enviar
	janelaReceptor := uint32(JanelaRecepcao)

	rtt := time.Duration(0) // RTT estimado (média móvel)
	rto := 1 * time.Second  // tempo para retransmitir por timeout
	ultimaResposta := time.Now()
	inicio := time.Now()
	enviados, retransmissoes := 0, 0
	var somaRTT time.Duration
	amostrasRTT := 0

	// medirRTT usa o tempo entre o envio e a confirmação de um pacote.
	// Só vale para pacotes que NÃO foram retransmitidos (algoritmo de Karn),
	// porque não saberíamos qual das cópias foi confirmada.
	medirRTT := func(s *segmento) {
		if s.retrans || s.sackado {
			return
		}
		amostra := time.Since(s.enviadoEm)
		// estatísticas para o relatório
		somaRTT += amostra
		amostrasRTT++
		if r.RTTMin == 0 || amostra < r.RTTMin {
			r.RTTMin = amostra
		}
		r.RTTMax = max(r.RTTMax, amostra)

		if rtt == 0 {
			rtt = amostra
		} else {
			rtt = (rtt*7 + amostra) / 8 // média móvel, como no TCP
		}
		rto = min(max(2*rtt, 200*time.Millisecond), 3*time.Second)
	}

	// progresso monta o retrato atual para AoProgredir
	progresso := func(fim bool) Progresso {
		pr := Progresso{
			Feito: min(int(max(base, 1)-1)*MSS, len(conteudo)), Total: len(conteudo),
			Tempo: time.Since(inicio), Pacotes: enviados, Retransmissoes: retransmissoes,
			RTT: rtt, RTTMin: r.RTTMin, RTTMax: r.RTTMax, Janela: int(proximo - base), Fim: fim,
		}
		if amostrasRTT > 0 {
			pr.RTTMedio = somaRTT / time.Duration(amostrasRTT)
		}
		return pr
	}
	ultimoProgresso := time.Now()

	enviarSegmento := func(seq uint32, ehRetrans bool) {
		s := segs[seq]
		Enviar(conn, destino, Pacote{Tipo: TipoDados, ConexaoID: id, Seq: seq, Dados: s.dados})
		s.enviadoEm = time.Now()
		enviados++
		if ehRetrans {
			s.retrans = true
			retransmissoes++
		}
	}

	for base < total {
		// 1) Envia pacotes novos enquanto couberem na janela
		//    (o menor valor entre a nossa janela e a anunciada pelo receptor)
		limite := base + min(uint32(Janela), max(janelaReceptor, 1))
		for proximo < total && proximo < limite {
			enviarSegmento(proximo, false)
			proximo++
		}

		// 2) Espera um ACK por pouco tempo
		p, origem, err := Ler(conn, 5*time.Millisecond)
		if err != nil && !EhTimeout(err) {
			if errors.Is(err, ErrCorrompido) {
				if Detalhes {
					fmt.Println("aviso:", err)
				}
			} else {
				return r, err
			}
		}
		if err == nil && p.ConexaoID != id {
			atenderOutroCliente(conn, origem, p)
		} else if err == nil && p.Tipo == TipoPing {
			// o receptor mede o RTT durante a transferência
			Enviar(conn, origem, Pacote{Tipo: TipoPong, ConexaoID: id, Seq: p.Seq})
		} else if err == nil && p.Tipo == TipoAck {
			// migração: mesmo ID vindo de outro endereço -> passamos a enviar para lá
			if !MesmoEndereco(origem, destino) {
				if Detalhes {
					fmt.Printf("Conexão %08x migrou: %s -> %s\n", id, destino, origem)
				}
				destino = origem
			}
			ultimaResposta = time.Now()
			janelaReceptor = uint32(p.Janela)

			// ACK cumulativo: tudo antes de p.Ack chegou
			if p.Ack > base && p.Ack <= total {
				medirRTT(segs[p.Ack-1])
				base = p.Ack
			}

			// SACK: marca os pacotes que chegaram fora de ordem
			maiorSackado := uint32(0)
			for _, b := range DecodificarSack(p.Dados) {
				for seq := max(b.Inicio, base); seq < b.Fim && seq < proximo; seq++ {
					medirRTT(segs[seq]) // só mede na primeira vez que é SACKado
					segs[seq].sackado = true
				}
				maiorSackado = max(maiorSackado, b.Fim)
			}

			// Retransmissão rápida: se pelo menos 3 pacotes depois de um "buraco"
			// já chegaram, o buraco provavelmente foi perdido. Retransmitimos só ele
			// (uma vez; se a retransmissão também se perder, o timeout cuida).
			for seq := base; seq+RetransRapida < maiorSackado; seq++ {
				s := segs[seq]
				if !s.sackado && !s.retrans {
					enviarSegmento(seq, true)
				}
			}
		}

		// 3) Timeout: retransmite quem está esperando ACK há mais que o RTO
		for seq := base; seq < proximo; seq++ {
			s := segs[seq]
			if !s.sackado && time.Since(s.enviadoEm) > rto {
				enviarSegmento(seq, true)
			}
		}

		if time.Since(ultimaResposta) > TempoMaxSemResposta {
			return r, errors.New("falha de comunicação: o outro lado parou de responder")
		}
		if AoProgredir != nil && time.Since(ultimoProgresso) > 200*time.Millisecond {
			AoProgredir(progresso(false))
			ultimoProgresso = time.Now()
		}
	}
	if AoProgredir != nil {
		AoProgredir(progresso(true))
	}

	r.Bytes = len(conteudo)
	r.Duracao = time.Since(inicio)
	r.Enviados = enviados
	r.Retransmissoes = retransmissoes
	r.Hash = fmt.Sprintf("%x", hash)
	if amostrasRTT > 0 {
		r.RTTMedio = somaRTT / time.Duration(amostrasRTT)
	}
	if AoProgredir != nil {
		return r, nil // quem mostrou o progresso já mostrou o resumo
	}
	fmt.Printf("Envio concluído: %d bytes em %.2fs (%.2f MB/s) | pacotes: %d | retransmissões: %d (%.2f%%) | RTT médio: %v (mín %v, máx %v)\n",
		r.Bytes, r.Duracao.Seconds(), r.Vazao(), r.Enviados, r.Retransmissoes, r.TaxaPerda(),
		r.RTTMedio.Round(time.Millisecond), r.RTTMin.Round(time.Millisecond), r.RTTMax.Round(time.Millisecond))
	return r, nil
}

// ReceberArquivo recebe um arquivo enviado por EnviarArquivo.
//
// msgInicial é reenviada a cada 1s enquanto nenhum dado chega
// (ex.: o pedido GET do cliente, ou o "ok" do servidor no PUT),
// assim se ela se perder o outro lado acaba recebendo.
// id é o Connection ID da conversa (veja EnviarArquivo).
func ReceberArquivo(conn *net.UDPConn, origem *net.UDPAddr, id uint32, msgInicial *Pacote) ([]byte, error) {
	recebidos := map[uint32][]byte{} // pacotes que chegaram fora de ordem
	var esperado uint32              // próximo pacote que queremos (em ordem)
	var total uint32                 // total de pacotes (0 = ainda não sabemos)
	var tamanho int
	var hashOriginal string
	var conteudo []byte

	enviarAck := func() {
		blocos := montarBlocosSack(recebidos)
		Enviar(conn, origem, Pacote{
			Tipo:      TipoAck,
			ConexaoID: id,
			Ack:       esperado,
			Janela:    uint16(JanelaRecepcao - len(recebidos)),
			NumSack:   uint8(len(blocos)),
			Dados:     CodificarSack(blocos),
		})
	}

	if msgInicial != nil {
		Enviar(conn, origem, *msgInicial)
	}
	ultimoEnvioInicial := time.Now()
	ultimaChegada := time.Now()
	chegouDados := false

	// métricas do receptor
	inicio := time.Now()
	pacotes, retransmissoes := 0, 0
	var maiorSeq uint32 // maior número de sequência que já chegou
	var rtt, rttMin, rttMax, somaRTT time.Duration
	amostrasRTT := 0
	var numPing uint32          // número do último PING enviado
	var pingEnviadoEm time.Time // quando ele foi enviado
	var ultimoPing time.Time
	ultimoProgresso := time.Now()

	progresso := func(fim bool) Progresso {
		pr := Progresso{
			Recebendo: true, Feito: len(conteudo), Total: tamanho, Tempo: time.Since(inicio),
			Pacotes: pacotes, Retransmissoes: retransmissoes,
			RTT: rtt, RTTMin: rttMin, RTTMax: rttMax, Janela: len(recebidos), Fim: fim,
		}
		if amostrasRTT > 0 {
			pr.RTTMedio = somaRTT / time.Duration(amostrasRTT)
		}
		return pr
	}

	for total == 0 || esperado < total {
		p, de, err := Ler(conn, 200*time.Millisecond)
		if err != nil && !EhTimeout(err) {
			if errors.Is(err, ErrCorrompido) {
				if Detalhes {
					fmt.Println("aviso:", err)
				}
				continue
			}
			return nil, err
		}

		// 200ms sem nada chegar: repete o último ACK. Se o nosso endereço mudou
		// (NAT trocou a porta), é esse ACK que avisa o emissor do endereço novo.
		if err != nil && chegouDados {
			enviarAck()
		}

		if err == nil && p.ConexaoID != id {
			atenderOutroCliente(conn, de, p)
		} else if err == nil {
			// migração: mesmo ID vindo de outro endereço -> os ACKs vão para lá
			if !MesmoEndereco(de, origem) {
				if Detalhes {
					fmt.Printf("Conexão %08x migrou: %s -> %s\n", id, origem, de)
				}
				origem = de
			}
			ultimaChegada = time.Now()
			switch p.Tipo {
			case TipoErro:
				return nil, errors.New(string(p.Dados))
			case TipoPong:
				// resposta do nosso PING: mede o RTT durante a transferência
				if p.Seq == numPing {
					rtt = time.Since(pingEnviadoEm)
					somaRTT += rtt
					amostrasRTT++
					if rttMin == 0 || rtt < rttMin {
						rttMin = rtt
					}
					rttMax = max(rttMax, rtt)
				}
			case TipoDados:
				chegouDados = true
				pacotes++
				// O receptor não sabe o que o emissor reenviou, mas como a rede não
				// reordena, um pacote que chega depois de um mais novo (ou repetido)
				// só pode ser uma retransmissão.
				_, repetido := recebidos[p.Seq]
				if p.Seq < esperado || p.Seq < maiorSeq || repetido {
					retransmissoes++
				}
				maiorSeq = max(maiorSeq, p.Seq)
				// guarda o pacote se ele estiver dentro da janela e for novo
				if p.Seq >= esperado && p.Seq < esperado+JanelaRecepcao {
					recebidos[p.Seq] = p.Dados
				}
				// entrega em ordem tudo o que já for possível
				for {
					d, ok := recebidos[esperado]
					if !ok {
						break
					}
					delete(recebidos, esperado)
					if esperado == 0 {
						tamanho, hashOriginal, err = lerMetadados(d)
						if err != nil {
							return nil, err
						}
						total = 1 + uint32((tamanho+MSS-1)/MSS)
						conteudo = make([]byte, 0, tamanho)
					} else {
						conteudo = append(conteudo, d...)
					}
					esperado++
				}
				enviarAck()
			}
		}

		if !chegouDados && msgInicial != nil && time.Since(ultimoEnvioInicial) > time.Second {
			Enviar(conn, origem, *msgInicial)
			ultimoEnvioInicial = time.Now()
		}
		if time.Since(ultimaChegada) > TempoMaxSemResposta {
			return nil, errors.New("falha de comunicação: o outro lado parou de enviar")
		}

		if AoProgredir != nil {
			// um PING por segundo para medir o RTT (o emissor responde no meio da transferência)
			if chegouDados && time.Since(ultimoPing) > time.Second {
				numPing++
				pingEnviadoEm = time.Now()
				ultimoPing = pingEnviadoEm
				Enviar(conn, origem, Pacote{Tipo: TipoPing, ConexaoID: id, Seq: numPing})
			}
			if time.Since(ultimoProgresso) > 200*time.Millisecond {
				AoProgredir(progresso(false))
				ultimoProgresso = time.Now()
			}
		}
	}
	if AoProgredir != nil {
		AoProgredir(progresso(true))
	}

	// Ficamos mais um pouco respondendo, caso nosso último ACK tenha se perdido
	// e o emissor reenvie algum pacote. Paramos após 2s sem receber dados
	// ou quando o outro lado já mandou outra coisa (sinal de que ele terminou).
	for {
		p, de, err := Ler(conn, 2*time.Second)
		if err != nil && EhTimeout(err) {
			break
		}
		if err == nil && p.ConexaoID == id {
			origem = de
			if p.Tipo == TipoPong {
				continue // resposta atrasada do nosso PING
			}
			if p.Tipo != TipoDados {
				break // esse pedido se perde, mas o cliente repete em 1s
			}
			enviarAck()
		}
	}

	// Verificação de integridade com SHA-256
	hashRecebido := fmt.Sprintf("%x", sha256.Sum256(conteudo))
	if Detalhes {
		fmt.Println("Hash original: ", hashOriginal)
		fmt.Println("Hash recebido: ", hashRecebido)
	}
	if len(conteudo) != tamanho || hashRecebido != hashOriginal {
		return nil, errors.New("arquivo corrompido: o hash não confere")
	}
	fmt.Println("Integridade OK (hashes iguais)")
	return conteudo, nil
}

// montarBlocosSack junta os números de sequência fora de ordem em intervalos.
// Ex.: recebidos {5,6,7,10,11} -> blocos [5,8) e [10,12)
func montarBlocosSack(recebidos map[uint32][]byte) []BlocoSack {
	seqs := make([]int, 0, len(recebidos))
	for s := range recebidos {
		seqs = append(seqs, int(s))
	}
	sort.Ints(seqs)

	var blocos []BlocoSack
	for _, s := range seqs {
		n := len(blocos)
		if n > 0 && blocos[n-1].Fim == uint32(s) {
			blocos[n-1].Fim++ // continua o bloco atual
		} else {
			if n == MaxBlocosSack {
				break
			}
			blocos = append(blocos, BlocoSack{Inicio: uint32(s), Fim: uint32(s) + 1})
		}
	}
	return blocos
}

// lerMetadados lê o segmento 0: "tamanho\nhash"
func lerMetadados(d []byte) (int, string, error) {
	partes := strings.SplitN(string(d), "\n", 2)
	if len(partes) != 2 {
		return 0, "", errors.New("metadados do arquivo inválidos")
	}
	tamanho, err := strconv.Atoi(partes[0])
	if err != nil {
		return 0, "", errors.New("metadados do arquivo inválidos")
	}
	return tamanho, partes[1], nil
}

// atenderOutroCliente responde quem não faz parte da transferência atual.
// O servidor atende um cliente por vez, então avisa que está ocupado.
func atenderOutroCliente(conn *net.UDPConn, de *net.UDPAddr, p Pacote) {
	switch p.Tipo {
	case TipoPing:
		Enviar(conn, de, Pacote{Tipo: TipoPong, ConexaoID: p.ConexaoID, Seq: p.Seq})
	case TipoDados, TipoAck, TipoErro:
		// restos de uma transferência antiga ou erro: ignora (responder erro com erro daria loop)
	default:
		Enviar(conn, de, Pacote{Tipo: TipoErro, ConexaoID: p.ConexaoID, Dados: []byte("servidor ocupado, tente novamente")})
	}
}
