package protocolo

import (
	"errors"
	"fmt"
	"math/rand"
	"net"
	"sync/atomic"
	"time"
)

// Emulador de rede: simula perda, latência e jitter dentro da aplicação.
// Só o servidor liga o emulador (flags -perda, -rtt e -jitter).
//
//   - Perda: aplicada nos dois sentidos.
//     Ex.: -perda 0.05 descarta 5% dos pacotes enviados e 5% dos recebidos.
//   - Latência: metade do RTT na saída e metade na entrada.
//     Ex.: -rtt 100ms segura cada pacote 50ms antes de enviar
//     e 50ms depois de receber (antes de entregar para a aplicação).
//   - Jitter: cada pacote ganha uma variação aleatória de até ±jitter/2
//     em cada sentido. A fila é FIFO, então um pacote nunca passa
//     na frente do anterior (não há reordenação).
//
// Funcionamento:
//
//	saída:   Enviar -> [fila de saída] -> espera o atraso -> socket
//	entrada: socket -> [fila de entrada] -> espera o atraso -> [prontos] -> Ler
type emulador struct {
	conn   *net.UDPConn
	perda  float64       // probabilidade de perda em cada sentido
	atraso time.Duration // atraso de cada sentido (rtt/2)
	jitter time.Duration // variação de cada sentido (jitter/2)

	filaSaida   chan pacoteAtrasado
	filaEntrada chan pacoteAtrasado
	prontos     chan pacoteAtrasado // pacotes que já cumpriram o atraso de entrada

	// contadores (atomic porque são usados por goroutines diferentes)
	totalSaida, perdidosSaida     atomic.Int64
	totalEntrada, perdidosEntrada atomic.Int64
}

// ZerarContadoresEmulador zera os contadores de pacotes (antes de cada medição).
func ZerarContadoresEmulador() {
	if emu == nil {
		return
	}
	emu.totalSaida.Store(0)
	emu.perdidosSaida.Store(0)
	emu.totalEntrada.Store(0)
	emu.perdidosEntrada.Store(0)
}

// PerdaRealEmulador devolve a % de pacotes que o emulador realmente descartou
// na saída e na entrada desde a última vez que os contadores foram zerados.
func PerdaRealEmulador() (saida, entrada float64) {
	if emu == nil {
		return 0, 0
	}
	if t := emu.totalSaida.Load(); t > 0 {
		saida = 100 * float64(emu.perdidosSaida.Load()) / float64(t)
	}
	if t := emu.totalEntrada.Load(); t > 0 {
		entrada = 100 * float64(emu.perdidosEntrada.Load()) / float64(t)
	}
	return saida, entrada
}

type pacoteAtrasado struct {
	dados    []byte
	endereco *net.UDPAddr
	liberar  time.Time // momento em que o pacote pode seguir
}

var emu *emulador // nil = sem emulação

var ErrTempoEsgotado = errors.New("tempo de espera esgotado")

// IniciarEmulador liga a emulação de rede no socket informado.
func IniciarEmulador(conn *net.UDPConn, perda float64, rtt, jitter time.Duration) {
	if perda <= 0 && rtt <= 0 && jitter <= 0 {
		return // nada para emular
	}
	e := &emulador{
		conn:        conn,
		perda:       perda,
		atraso:      rtt / 2,
		jitter:      jitter / 2,
		filaSaida:   make(chan pacoteAtrasado, 100000),
		filaEntrada: make(chan pacoteAtrasado, 100000),
		prontos:     make(chan pacoteAtrasado, 100000),
	}

	go e.lerSocket()
	// saída: depois do atraso, envia de verdade pelo socket
	go e.esvaziarFila(e.filaSaida, func(p pacoteAtrasado) {
		conn.WriteToUDP(p.dados, p.endereco)
	})
	// entrada: depois do atraso, deixa disponível para a aplicação (Ler)
	go e.esvaziarFila(e.filaEntrada, func(p pacoteAtrasado) {
		e.prontos <- p
	})

	emu = e
	fmt.Printf("Emulador de rede: perda %.1f%% em cada sentido, RTT +%v, jitter ±%v\n",
		perda*100, rtt, jitter)
}

// perdeu sorteia se o pacote deve ser descartado.
func (e *emulador) perdeu() bool {
	return rand.Float64() < e.perda
}

// quandoLiberar calcula até quando o pacote fica no buffer: agora + atraso ± jitter.
func (e *emulador) quandoLiberar() time.Time {
	atraso := e.atraso
	if e.jitter > 0 {
		// valor aleatório entre -jitter e +jitter
		atraso += time.Duration(rand.Int63n(int64(2*e.jitter))) - e.jitter
	}
	if atraso < 0 {
		atraso = 0
	}
	return time.Now().Add(atraso)
}

// enviar é chamado no lugar do WriteToUDP quando o emulador está ligado.
func (e *emulador) enviar(dados []byte, destino *net.UDPAddr) {
	e.totalSaida.Add(1)
	if e.perdeu() {
		e.perdidosSaida.Add(1)
		return // perdido na saída
	}
	e.filaSaida <- pacoteAtrasado{dados, destino, e.quandoLiberar()}
}

// lerSocket fica lendo o socket o tempo todo e coloca os pacotes na fila de entrada.
func (e *emulador) lerSocket() {
	for {
		buf := make([]byte, TamMaxPacote+100)
		n, origem, err := e.conn.ReadFromUDP(buf)
		if err != nil {
			return // socket fechado
		}
		e.totalEntrada.Add(1)
		if e.perdeu() {
			e.perdidosEntrada.Add(1)
			continue // perdido na entrada
		}
		e.filaEntrada <- pacoteAtrasado{buf[:n], origem, e.quandoLiberar()}
	}
}

// esvaziarFila tira os pacotes em ordem (FIFO), espera o horário de cada um
// e chama "entregar". Como é FIFO, o jitter não reordena os pacotes.
func (e *emulador) esvaziarFila(fila chan pacoteAtrasado, entregar func(pacoteAtrasado)) {
	for p := range fila {
		time.Sleep(time.Until(p.liberar))
		entregar(p)
	}
}

// ler é chamado no lugar do ReadFromUDP quando o emulador está ligado.
func (e *emulador) ler(espera time.Duration) (Pacote, *net.UDPAddr, error) {
	timer := time.NewTimer(espera)
	defer timer.Stop()
	select {
	case p := <-e.prontos:
		pac, err := Decodificar(p.dados)
		return pac, p.endereco, err
	case <-timer.C:
		return Pacote{}, nil, ErrTempoEsgotado
	}
}
