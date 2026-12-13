// Dashboard web do servidor (ponto extra).
//
// Com a flag -web :8080 o servidor também abre uma página HTTP que mostra,
// atualizando a cada segundo, o que o enunciado pede: RTT, throughput,
// perdas, retransmissões e janela atual. Mostra também os clientes logados
// (com o RTT medido de cada um) e o histórico das últimas transferências.
//
// Funciona assim: o servidor guarda tudo na variável "painel"; a página
// HTML (no fim deste arquivo) busca /dados (JSON) a cada segundo e desenha.
package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sort"
	"sync"
	"time"

	"udpft/protocolo"
)

// Transferencia é uma linha do histórico do dashboard.
type Transferencia struct {
	Tipo           string  `json:"tipo"` // "download" ou "upload"
	Arquivo        string  `json:"arquivo"`
	Cliente        string  `json:"cliente"` // Connection ID
	Hora           string  `json:"hora"`
	Status         string  `json:"status"` // "em andamento", "ok" ou "falhou: ..."
	Feito          int     `json:"feito"`  // bytes
	Total          int     `json:"total"`
	Segundos       float64 `json:"segundos"`
	Vazao          float64 `json:"vazao"` // throughput em MB/s
	Pacotes        int     `json:"pacotes"`
	Retransmissoes int     `json:"retransmissoes"`
	TaxaRetrans    float64 `json:"taxa_retrans"` // % de retransmissões
	RTT            float64 `json:"rtt_ms"`       // RTT mais recente
	RTTMedio       float64 `json:"rtt_medio"`    // ms

	// perda real: pacotes descartados de verdade (contados no emulador do servidor)
	Emulador     bool    `json:"emulador"` // false = sem emulador, só dá para estimar pelas retransmissões
	PerdaSaida   float64 `json:"perda_saida"`
	PerdaEntrada float64 `json:"perda_entrada"`

	// janela atual
	EmVoo         int `json:"em_voo"`         // download: pacotes enviados e ainda não confirmados
	LimiteJanela  int `json:"limite_janela"`  // download: min(janela do servidor, janela anunciada)
	ForaDeOrdem   int `json:"fora_de_ordem"`  // upload: pacotes guardados esperando um buraco
	JanelaAnuncio int `json:"janela_anuncio"` // janela anunciada pelo receptor
}

// Cliente é uma linha da tabela de clientes logados.
type Cliente struct {
	ID       string  `json:"id"`
	Endereco string  `json:"endereco"`
	RTT      float64 `json:"rtt_ms"` // último RTT medido pelo protocolo (0 = ainda não medido)
}

// painel guarda o que o dashboard mostra. O mutex é necessário porque o
// servidor escreve (laço principal) enquanto o HTTP lê (outra goroutine).
var painel struct {
	sync.Mutex
	inicio         time.Time
	porta          int
	clientes       map[string]*Cliente // Connection ID -> cliente
	transferencias []*Transferencia    // mais antiga primeiro
	atual          *Transferencia      // transferência em andamento (nil = nenhuma)
}

// iniciarDashboard sobe o servidor HTTP em outra goroutine.
func iniciarDashboard(endereco string, porta int) {
	painel.inicio = time.Now()
	painel.porta = porta
	painel.clientes = map[string]*Cliente{}

	// o protocolo chama esta função a cada 200ms durante uma transferência
	protocolo.AoProgredir = func(p protocolo.Progresso) {
		painel.Lock()
		defer painel.Unlock()
		if painel.atual != nil {
			preencher(painel.atual, p)
		}
	}

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		fmt.Fprint(w, paginaHTML)
	})
	http.HandleFunc("/dados", enviarDados)

	go func() {
		log.Printf("Dashboard em http://localhost%s", endereco)
		if err := http.ListenAndServe(endereco, nil); err != nil {
			log.Println("erro no dashboard:", err)
		}
	}()
}

// preencher copia o progresso do protocolo para a linha do dashboard.
func preencher(t *Transferencia, p protocolo.Progresso) {
	ms := func(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
	t.Feito, t.Total = p.Feito, p.Total
	t.Segundos = p.Tempo.Seconds()
	if t.Segundos > 0 {
		t.Vazao = float64(p.Feito) / t.Segundos / 1e6
	}
	t.Pacotes, t.Retransmissoes = p.Pacotes, p.Retransmissoes
	if p.Pacotes > 0 {
		t.TaxaRetrans = 100 * float64(p.Retransmissoes) / float64(p.Pacotes)
	}
	t.RTT, t.RTTMedio = ms(p.RTT), ms(p.RTTMedio)

	// perda real contada pelo emulador (só existe se o servidor rodar com -perda)
	t.Emulador = *perda > 0
	t.PerdaSaida, t.PerdaEntrada = protocolo.PerdaRealEmulador()

	// janela atual
	t.JanelaAnuncio = p.JanelaAnuncio
	if p.Recebendo { // upload: o servidor é o receptor
		t.ForaDeOrdem = p.Janela
	} else { // download: o servidor é o emissor
		t.EmVoo = p.Janela
		t.LimiteJanela = min(protocolo.Janela, max(p.JanelaAnuncio, 1))
	}

	// guarda o RTT medido para a tabela de clientes
	if c := painel.clientes[t.Cliente]; c != nil && p.RTT > 0 {
		c.RTT = ms(p.RTT)
	}
}

// comecarTransferencia registra uma transferência nova como "em andamento".
func comecarTransferencia(tipo, arquivo string, id uint32, total int) {
	painel.Lock()
	defer painel.Unlock()
	t := &Transferencia{Tipo: tipo, Arquivo: arquivo, Cliente: fmt.Sprintf("%08x", id),
		Hora: time.Now().Format("15:04:05"), Status: "em andamento", Total: total}
	painel.transferencias = append(painel.transferencias, t)
	if len(painel.transferencias) > 20 { // guarda só as 20 últimas
		painel.transferencias = painel.transferencias[1:]
	}
	painel.atual = t
}

// terminarTransferencia marca a transferência atual como concluída ou com falha.
func terminarTransferencia(err error) {
	painel.Lock()
	defer painel.Unlock()
	if painel.atual == nil {
		return
	}
	if err != nil {
		painel.atual.Status = "falhou: " + err.Error()
	} else {
		painel.atual.Status = "ok"
	}
	painel.atual = nil
}

// atualizarClientes copia a lista de clientes logados para o dashboard.
func atualizarClientes() {
	painel.Lock()
	defer painel.Unlock()
	if painel.clientes == nil {
		return // dashboard desligado
	}
	for id, endereco := range autenticados {
		chave := fmt.Sprintf("%08x", id)
		if c := painel.clientes[chave]; c != nil {
			c.Endereco = endereco // pode ter migrado
		} else {
			painel.clientes[chave] = &Cliente{ID: chave, Endereco: endereco}
		}
	}
}

// enviarDados responde /dados com o estado atual em JSON.
func enviarDados(w http.ResponseWriter, r *http.Request) {
	painel.Lock()
	defer painel.Unlock()

	clientes := []*Cliente{}
	for _, c := range painel.clientes {
		clientes = append(clientes, c)
	}
	sort.Slice(clientes, func(i, j int) bool { return clientes[i].ID < clientes[j].ID })

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"porta":          painel.porta,
		"janela":         protocolo.Janela,
		"ligado_ha":      time.Since(painel.inicio).Round(time.Second).String(),
		"clientes":       clientes,
		"transferencias": painel.transferencias,
	})
}

// paginaHTML é a página do dashboard: HTML + CSS + um pouco de JavaScript
// que busca /dados a cada segundo e redesenha.
const paginaHTML = `<!DOCTYPE html>
<html lang="pt-br">
<head>
<meta charset="utf-8">
<title>Dashboard do servidor</title>
<style>
  body { font-family: system-ui, sans-serif; margin: 24px; background: #f6f7f9; color: #1d2330; }
  h1 { font-size: 20px; margin: 0 0 16px; }
  h2 { font-size: 15px; margin: 24px 0 8px; color: #4a5468; }
  .cards { display: grid; grid-template-columns: repeat(auto-fit, minmax(170px, 1fr)); gap: 12px; }
  .card { background: #fff; border: 1px solid #e1e4ea; border-radius: 8px; padding: 12px 14px; }
  .card .rotulo { font-size: 12px; color: #6b7487; }
  .card .valor { font-size: 20px; font-weight: 600; margin-top: 4px; font-variant-numeric: tabular-nums; }
  .card .nota { font-size: 12px; color: #6b7487; margin-top: 2px; }
  .barra { height: 14px; background: #e1e4ea; border-radius: 7px; overflow: hidden; margin: 8px 0 12px; }
  .barra div { height: 100%; background: #2f6fde; transition: width .3s; }
  table { width: 100%; border-collapse: collapse; background: #fff; border: 1px solid #e1e4ea; font-size: 13px; }
  th, td { padding: 7px 10px; text-align: left; border-bottom: 1px solid #eef0f3; font-variant-numeric: tabular-nums; }
  th { font-weight: 600; color: #4a5468; background: #fafbfc; }
  td.num, th.num { text-align: right; }
  .ok { color: #1f8a4c; } .falha { color: #c23b3b; } .andamento { color: #2f6fde; }
  .vazio { color: #6b7487; padding: 8px 0; }
</style>
</head>
<body>
<h1>Dashboard do servidor <span id="titulo"></span></h1>

<div class="cards" id="cards"></div>

<h2>Transferência em andamento</h2>
<div id="atual"></div>

<h2>Clientes logados</h2>
<div id="clientes"></div>

<h2>Últimas transferências</h2>
<div id="historico"></div>

<script>
const mb = b => (b / 1e6).toFixed(1) + " MB";
const ms = v => v ? v.toFixed(1) + " ms" : "—";
const pct = v => v.toFixed(2) + "%";
const card = (rotulo, valor, nota) => '<div class="card"><div class="rotulo">' + rotulo + '</div><div class="valor">' +
  valor + '</div>' + (nota ? '<div class="nota">' + nota + '</div>' : '') + '</div>';

// perda real (contada no emulador) ou, sem emulador, estimada pelas retransmissões
function perda(t) {
  if (t.emulador) return "saída " + pct(t.perda_saida) + " · entrada " + pct(t.perda_entrada);
  return "~" + pct(t.taxa_retrans) + " (estimada)";
}

// janela atual: no download o servidor envia, no upload ele recebe
function janela(t) {
  if (t.tipo === "download")
    return t.em_voo + " em voo de " + t.limite_janela + " permitidos · cliente anuncia " + t.janela_anuncio + " livres";
  return t.fora_de_ordem + " fora de ordem · servidor anuncia " + t.janela_anuncio + " livres";
}

async function atualizar() {
  let d;
  try { d = await (await fetch("/dados")).json(); }
  catch (e) { document.getElementById("titulo").textContent = "(servidor fora do ar)"; return; }

  const ts = d.transferencias || [];
  const ok = ts.filter(t => t.status === "ok");
  const bytes = ok.reduce((s, t) => s + t.feito, 0);
  // rede medida: a transferência mais recente que já tem RTT
  const ultima = ts.slice().reverse().find(t => t.rtt_medio > 0);

  document.getElementById("titulo").textContent = "— porta UDP " + d.porta;
  document.getElementById("cards").innerHTML =
    card("RTT medido", ultima ? ms(ultima.rtt_medio) : "—", ultima ? "médio da última transferência" : "ainda sem transferência") +
    card("Perda medida", ultima ? perda(ultima) : "—", ultima ? (ultima.emulador ? "pacotes descartados de verdade" : "") : "") +
    card("Throughput", ultima ? ultima.vazao.toFixed(2) + " MB/s" : "—", ultima ? "última transferência" : "") +
    card("Janela de envio", d.janela + " pacotes", "configurada no servidor") +
    card("Clientes logados", (d.clientes || []).length) +
    card("Transferido", mb(bytes), ok.length + " transferências ok · ligado há " + d.ligado_ha);

  const a = ts.find(t => t.status === "em andamento");
  document.getElementById("atual").innerHTML = !a ? '<div class="card vazio">Nenhuma no momento.</div>' :
    '<div class="card"><b>' + a.tipo + '</b> de ' + a.arquivo + ' (cliente ' + a.cliente + ') · ' +
    mb(a.feito) + ' de ' + mb(a.total) +
    '<div class="barra"><div style="width:' + (a.total ? 100 * a.feito / a.total : 0) + '%"></div></div>' +
    '<div class="cards">' +
      card("RTT", a.rtt_ms ? ms(a.rtt_ms) : "medindo...", "médio " + ms(a.rtt_medio)) +
      card("Throughput", a.vazao.toFixed(2) + " MB/s") +
      card("Perdas", perda(a)) +
      card("Retransmissões", a.retransmissoes, pct(a.taxa_retrans) + " de " + a.pacotes + " pacotes") +
      card("Janela atual", a.tipo === "download" ? a.em_voo + " / " + a.limite_janela : a.janela_anuncio + " livres", janela(a)) +
    '</div></div>';

  const cl = d.clientes || [];
  document.getElementById("clientes").innerHTML = !cl.length ? '<div class="vazio">Nenhum.</div>' :
    '<table><tr><th>Connection ID</th><th>Endereço</th><th class="num">RTT medido</th></tr>' +
    cl.map(c => '<tr><td>' + c.id + '</td><td>' + c.endereco + '</td><td class="num">' + ms(c.rtt_ms) + '</td></tr>').join("") +
    '</table>';

  document.getElementById("historico").innerHTML = !ts.length ? '<div class="vazio">Nenhuma ainda.</div>' :
    '<table><tr><th>Hora</th><th>Tipo</th><th>Arquivo</th><th>Cliente</th><th class="num">Tamanho</th>' +
    '<th class="num">Tempo</th><th class="num">Throughput</th><th class="num">RTT médio</th>' +
    '<th class="num">Retransmissões</th><th>Perdas</th><th>Status</th></tr>' +
    ts.slice().reverse().map(t => {
      const cls = t.status === "ok" ? "ok" : t.status === "em andamento" ? "andamento" : "falha";
      return '<tr><td>' + t.hora + '</td><td>' + t.tipo + '</td><td>' + t.arquivo + '</td><td>' + t.cliente +
        '</td><td class="num">' + mb(t.total) + '</td><td class="num">' + t.segundos.toFixed(1) + ' s</td>' +
        '<td class="num">' + t.vazao.toFixed(2) + ' MB/s</td><td class="num">' + ms(t.rtt_medio) +
        '</td><td class="num">' + t.retransmissoes + ' (' + pct(t.taxa_retrans) + ')</td><td>' + perda(t) +
        '</td><td class="' + cls + '">' + t.status + '</td></tr>';
    }).join("") + '</table>';
}

atualizar();
setInterval(atualizar, 1000);
</script>
</body>
</html>
`
