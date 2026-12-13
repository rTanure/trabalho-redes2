// Pacote protocolo implementa o formato dos pacotes do nosso protocolo
// e as funções básicas para enviar e receber pacotes pelo UDP.
package protocolo

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"net"
	"time"
)

// Tamanhos
const (
	TamCabecalho = 22                 // bytes do cabeçalho
	MSS          = 1400               // máximo de bytes de dados por pacote
	TamMaxPacote = TamCabecalho + MSS // tamanho máximo de um pacote
)

// Tipos de mensagem
const (
	TipoLogin    uint8 = 1  // cliente -> servidor: senha
	TipoLoginOK  uint8 = 2  // servidor -> cliente: login aceito
	TipoLista    uint8 = 3  // cliente pede a lista de arquivos
	TipoGet      uint8 = 4  // cliente pede um arquivo (download)
	TipoPut      uint8 = 5  // cliente quer enviar um arquivo (upload)
	TipoResposta uint8 = 6  // resposta genérica (texto)
	TipoErro     uint8 = 7  // mensagem de erro (texto)
	TipoDados    uint8 = 8  // pedaço do arquivo
	TipoAck      uint8 = 9  // confirmação (ACK cumulativo + blocos SACK)
	TipoPing     uint8 = 10 // usado para medir o RTT (mini-CDN)
	TipoPong     uint8 = 11 // resposta do ping
)

// Pacote é a representação de um pacote do nosso protocolo.
//
// Formato do cabeçalho (22 bytes, big-endian):
//
//	byte 0      Tipo       tipo da mensagem
//	byte 1      NumSack    quantidade de blocos SACK no campo de dados (só no ACK)
//	bytes 2-3   Janela     janela anunciada pelo receptor (em pacotes)
//	bytes 4-7   ConexaoID  identifica o cliente (Connection ID, como no QUIC)
//	bytes 8-11  Seq        número de sequência do pacote
//	bytes 12-15 Ack        próximo número de sequência esperado (ACK cumulativo)
//	bytes 16-17 Tamanho    quantidade de bytes de dados
//	bytes 18-21 Checksum   CRC32 do pacote inteiro (com este campo zerado)
type Pacote struct {
	Tipo      uint8
	NumSack   uint8
	Janela    uint16
	ConexaoID uint32
	Seq       uint32
	Ack       uint32
	Dados     []byte
}

// MeuID é o Connection ID que o servidor deu para este cliente no login.
// Enviar coloca ele em todo pacote que ainda não tem ID.
// No servidor fica 0 (ele responde com o ID de quem perguntou).
var MeuID uint32

// BlocoSack indica um intervalo de pacotes recebidos fora de ordem: [Inicio, Fim)
type BlocoSack struct {
	Inicio uint32
	Fim    uint32
}

var ErrCorrompido = errors.New("pacote corrompido (checksum não confere)")

// Codificar transforma o pacote em bytes para enviar pela rede.
func (p Pacote) Codificar() []byte {
	b := make([]byte, TamCabecalho+len(p.Dados))
	b[0] = p.Tipo
	b[1] = p.NumSack
	binary.BigEndian.PutUint16(b[2:4], p.Janela)
	binary.BigEndian.PutUint32(b[4:8], p.ConexaoID)
	binary.BigEndian.PutUint32(b[8:12], p.Seq)
	binary.BigEndian.PutUint32(b[12:16], p.Ack)
	binary.BigEndian.PutUint16(b[16:18], uint16(len(p.Dados)))
	copy(b[TamCabecalho:], p.Dados)

	// checksum calculado com o campo checksum ainda zerado
	soma := crc32.ChecksumIEEE(b)
	binary.BigEndian.PutUint32(b[18:22], soma)
	return b
}

// Decodificar lê os bytes recebidos e verifica se o pacote está íntegro.
func Decodificar(b []byte) (Pacote, error) {
	var p Pacote
	if len(b) < TamCabecalho {
		return p, ErrCorrompido
	}
	tamanho := int(binary.BigEndian.Uint16(b[16:18]))
	if TamCabecalho+tamanho != len(b) {
		return p, ErrCorrompido
	}

	// confere o checksum: zera o campo e recalcula
	somaRecebida := binary.BigEndian.Uint32(b[18:22])
	copia := make([]byte, len(b))
	copy(copia, b)
	copia[18], copia[19], copia[20], copia[21] = 0, 0, 0, 0
	if crc32.ChecksumIEEE(copia) != somaRecebida {
		return p, ErrCorrompido
	}

	p.Tipo = b[0]
	p.NumSack = b[1]
	p.Janela = binary.BigEndian.Uint16(b[2:4])
	p.ConexaoID = binary.BigEndian.Uint32(b[4:8])
	p.Seq = binary.BigEndian.Uint32(b[8:12])
	p.Ack = binary.BigEndian.Uint32(b[12:16])
	p.Dados = copia[TamCabecalho:]
	return p, nil
}

// CodificarSack coloca os blocos SACK no campo de dados do ACK (8 bytes por bloco).
func CodificarSack(blocos []BlocoSack) []byte {
	b := make([]byte, 8*len(blocos))
	for i, bl := range blocos {
		binary.BigEndian.PutUint32(b[i*8:], bl.Inicio)
		binary.BigEndian.PutUint32(b[i*8+4:], bl.Fim)
	}
	return b
}

// DecodificarSack lê os blocos SACK do campo de dados do ACK.
func DecodificarSack(dados []byte) []BlocoSack {
	var blocos []BlocoSack
	for i := 0; i+8 <= len(dados); i += 8 {
		blocos = append(blocos, BlocoSack{
			Inicio: binary.BigEndian.Uint32(dados[i:]),
			Fim:    binary.BigEndian.Uint32(dados[i+4:]),
		})
	}
	return blocos
}

// Enviar manda um pacote para o endereço de destino.
// Se o emulador de rede estiver ligado neste socket, o pacote passa por ele.
func Enviar(conn *net.UDPConn, destino *net.UDPAddr, p Pacote) error {
	if p.ConexaoID == 0 {
		p.ConexaoID = MeuID
	}
	if emu != nil && emu.conn == conn {
		emu.enviar(p.Codificar(), destino)
		return nil
	}
	_, err := conn.WriteToUDP(p.Codificar(), destino)
	return err
}

// Ler espera um pacote por no máximo "espera" tempo.
func Ler(conn *net.UDPConn, espera time.Duration) (Pacote, *net.UDPAddr, error) {
	if emu != nil && emu.conn == conn {
		// Emulador de rede já salvou em um bufffer e só está segurando pelo tempo emulado
		return emu.ler(espera)
	}
	buf := make([]byte, TamMaxPacote+100)
	conn.SetReadDeadline(time.Now().Add(espera))
	n, origem, err := conn.ReadFromUDP(buf)
	if err != nil {
		return Pacote{}, nil, err
	}
	p, err := Decodificar(buf[:n])
	return p, origem, err
}

// EhTimeout diz se o erro foi apenas o tempo de espera acabando.
func EhTimeout(err error) bool {
	if errors.Is(err, ErrTempoEsgotado) {
		return true
	}
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// MesmoEndereco compara dois endereços UDP.
func MesmoEndereco(a, b *net.UDPAddr) bool {
	return a != nil && b != nil && a.String() == b.String()
}
