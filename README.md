# Transferência confiável de arquivos sobre UDP (CSI510 – Redes II)

Cliente e servidor em Go que transferem arquivos sobre UDP. A confiabilidade
é feita pelo próprio protocolo: números de sequência, ACK, checksum, timeout,
janela deslizante e **SACK** (Selective Acknowledgment).

## Estrutura

```
protocolo/pacote.go         formato do pacote (cabeçalho), checksum, enviar/ler
protocolo/transferencia.go  janela deslizante com SACK (EnviarArquivo / ReceberArquivo)
protocolo/emulador.go       simulação de perda, latência e jitter (usada pelo servidor)
servidor/main.go            servidor: login, lista, download, upload
cliente/main.go             cliente: escolha do servidor (mini-CDN), menu de comandos
```

## Como compilar e executar

Precisa do Go 1.21 ou mais novo.

```bash
go build -o bin/servidor ./servidor
go build -o bin/cliente ./cliente
```

Servidor (os arquivos disponíveis ficam na pasta `arquivos/`):

```bash
./bin/servidor -porta 9000 -senha redes -pasta arquivos
```

Cliente:

```bash
./bin/cliente -servidores 127.0.0.1:9000
Senha:                                  (não aparece ao digitar)
Conectado em 127.0.0.1:9000 - digite help para ver os comandos
127.0.0.1:9000> ls
127.0.0.1:9000> download teste.bin      (salva em downloads/)
127.0.0.1:9000> upload /caminho/arquivo (envia para a pasta do servidor)
127.0.0.1:9000> exit
```

| comando            | apelido   | o que faz                           |
|--------------------|-----------|-------------------------------------|
| `ls`               | `lista`   | lista os arquivos do servidor       |
| `download <nome>`  | `baixar`  | baixa um arquivo                    |
| `upload <caminho>` | `enviar`  | envia um arquivo local              |
| `migrar`           |           | troca a porta local (simula troca de rede); o login continua |
| `log [on\|off]`    | `logs`    | liga/desliga os detalhes (sem argumento: inverte) |
| `help`             | `ajuda`   | mostra os comandos                  |
| `exit`             | `sair`    | sai                                 |

Métricas que o cliente mostra:

- escolha do servidor: RTT médio, mínimo e máximo dos 3 PINGs e quantos voltaram;
- login, `ls` e pedido de upload: tempo de resposta e número da tentativa;
- download e upload: barra de progresso atualizada a cada 200 ms e, embaixo,
  vazão, RTT (atual, mínimo, médio e máximo), pacotes, retransmissões (com %)
  e pacotes em voo (upload) ou guardados fora de ordem (download).
  No download o RTT vem de um PING por segundo que o servidor responde no
  meio da transferência, e as retransmissões são contadas no receptor
  (pacote que chega depois de um mais novo, ou repetido).
  Fora de um terminal (saída redirecionada) só aparece o resumo final.

Se a tela ficar poluída, `log off` (ou a flag `-log=false`) esconde os
detalhes: tempo de resposta dos pedidos, linhas de métricas (fica só a
barra), hashes, avisos e a tabela de RTT dos servidores. `log on` volta.

A senha errada é pedida de novo (até 3 vezes). Para scripts, a senha pode
ser passada com `-senha redes`.

Flag opcional (nos dois programas): `-janela N`, o tamanho da janela de envio
em pacotes (padrão 64). Cada lado usa a sua janela quando é ele que envia.

### Simulação de rede (só no servidor)

| flag      | padrão | significado                                                        |
|-----------|--------|--------------------------------------------------------------------|
| `-perda`  | 0      | perda em cada sentido (`0.05` = 5% dos pacotes que saem e 5% dos que entram) |
| `-rtt`    | 0      | RTT extra; metade antes de enviar e metade antes de entregar à aplicação |
| `-jitter` | 0      | variação aleatória do atraso (±jitter/2 em cada sentido)          |

Os pacotes ficam num buffer FIFO pelo tempo do atraso (`protocolo/emulador.go`),
então o jitter não reordena os pacotes.

Cenários do enunciado (rodar um de cada vez):

```bash
./bin/servidor -janela 512 -rtt 25ms                 # cenário 1
./bin/servidor -janela 512 -rtt 100ms                # cenário 2
./bin/servidor -janela 512 -rtt 100ms -perda 0.05    # cenário 3
./bin/servidor -janela 512 -rtt 400ms -perda 0.05    # cenário 4
```

Com RTT alto, use uma janela maior: a vazão máxima é perto de
`janela × 1400 bytes / RTT` (ex.: 512 pacotes a 100 ms ≈ 7 MB/s).

Para gerar um arquivo de teste de 80 MB: `head -c 80M /dev/urandom > arquivos/teste80.bin`

## Cabeçalho do protocolo (22 bytes)

| bytes | campo    | descrição                                                    |
|-------|----------|--------------------------------------------------------------|
| 0     | Tipo     | tipo da mensagem (tabela abaixo)                             |
| 1     | NumSack  | quantidade de blocos SACK (só no ACK)                        |
| 2-3   | Janela   | janela anunciada pelo receptor (pacotes que ainda cabem)     |
| 4-7   | ConexaoID| Connection ID do cliente, dado pelo servidor no login        |
| 8-11  | Seq      | número de sequência do pacote de dados                       |
| 12-15 | Ack      | ACK cumulativo: próximo pacote esperado                      |
| 16-17 | Tamanho  | bytes de dados depois do cabeçalho (máx. 1400)               |
| 18-21 | Checksum | CRC32 do pacote inteiro, calculado com este campo zerado     |

Tipos: `1 LOGIN`, `2 LOGIN_OK`, `3 LISTA`, `4 GET`, `5 PUT`, `6 RESPOSTA`,
`7 ERRO`, `8 DADOS`, `9 ACK`, `10 PING`, `11 PONG`.

No ACK, o campo de dados leva os blocos SACK: cada bloco tem 8 bytes
(`Inicio` e `Fim`, 4 bytes cada) e indica que os pacotes `[Inicio, Fim)`
chegaram fora de ordem.

## Como funciona

### Comandos
1. O cliente manda `LOGIN` com a senha; o servidor responde `LOGIN_OK` ou `ERRO`.
   O servidor guarda os endereços autenticados e recusa pedidos dos outros.
2. Pedidos simples (`LOGIN`, `LISTA`, `PUT`) são reenviados se a resposta
   não chegar em 1s (até 5 tentativas).

### Transferência (janela deslizante com SACK)
- O arquivo é dividido em pacotes de 1400 bytes. O **pacote 0** leva os
  metadados: tamanho do arquivo e o hash SHA-256.
- O emissor mantém `base` (primeiro pacote não confirmado) e `proximo`
  (próximo pacote novo). Ele pode ter até `min(janela, janela do receptor)`
  pacotes em trânsito.
- O receptor guarda os pacotes fora de ordem e entrega **em ordem**. A cada
  pacote recebido ele envia um ACK com:
  - `Ack` = próximo pacote esperado (ACK cumulativo);
  - blocos **SACK** com os intervalos que já chegaram fora de ordem.
- Com o SACK, o emissor sabe exatamente quais pacotes faltam e
  **retransmite só os perdidos** (diferente do Go-Back-N, que reenvia tudo
  a partir do perdido):
  - **retransmissão rápida**: se 3 ou mais pacotes depois de um "buraco" já
    chegaram, o buraco é considerado perdido e é reenviado;
  - **timeout**: pacote sem confirmação há mais que o RTO é reenviado.
- **RTT/RTO**: média móvel do tempo entre envio e confirmação
  (`rtt = 7/8·rtt + 1/8·amostra`, `RTO = 2·rtt`, entre 200 ms e 3 s).
  Pacotes retransmitidos não entram na medida (algoritmo de Karn).
- No fim, o receptor calcula o SHA-256 do que recebeu e mostra
  **hash original** e **hash recebido**.

### Tratamento de erros
- Pacote com checksum errado ou tamanho inválido → descartado com aviso
  (o emissor retransmite depois).
- 10 s sem resposta do outro lado → erro "falha de comunicação".
- Senha errada, arquivo inexistente e pedido sem login → mensagem `ERRO`.
- Hash diferente no final → erro "arquivo corrompido".

### Mini-CDN
Com mais de um servidor em `-servidores`, o cliente manda 3 `PING` para cada
um, calcula o RTT médio e conecta no de **menor RTT**:

```bash
./bin/cliente -servidores 10.0.0.5:9000,200.1.2.3:9000
  10.0.0.5:9000          RTT = 1.2ms
  200.1.2.3:9000         RTT = 48ms
Servidor escolhido: 10.0.0.5:9000 (menor RTT: 1.2ms)
```

É a mesma ideia do mapeamento das CDNs: mandar o cliente para a réplica
mais próxima (menor atraso).

**Servidores pelo DNS.** Em vez de digitar os endereços, o cliente pode
consultar um nome DNS, como no mapeamento das CDNs. Ele tenta dois tipos de
registro, nesta ordem:

1. **SRV `_rft._udp.<nome>`**: cada registro traz o nome do servidor **e a
   porta** (além de prioridade e peso). Assim, cada servidor pode usar uma
   porta diferente.
2. **A/AAAA de `<nome>`** (se não houver SRV): cada IP do nome é um
   servidor, todos na porta de `-porta`.

```bash
./bin/cliente -url meugrupo.com                       # usa o SRV _rft._udp.meugrupo.com
./bin/cliente -url servidores.meugrupo.com            # sem SRV: IPs do nome, porta 9000 (padrão)
./bin/cliente -url servidores.meugrupo.com -porta 9100
```

Exemplo de registros (prioridade, peso, porta, alvo):

```
srv1.meugrupo.com.        60 IN A    203.0.113.10
srv2.meugrupo.com.        60 IN A    198.51.100.20
_rft._udp.meugrupo.com.   60 IN SRV  10 10 9000 srv1.meugrupo.com.
_rft._udp.meugrupo.com.   60 IN SRV  10 10 9001 srv2.meugrupo.com.
```

Para conferir: `dig +short SRV _rft._udp.meugrupo.com`.
Teste local: `-url localhost` (sem SRV; resolve para 127.0.0.1 e ::1).
Se `-servidores` também for informado, as duas listas são somadas.

## Dashboard web (ponto extra)

Com a flag `-web`, o servidor também abre uma página HTTP com as métricas,
atualizada a cada segundo:

```bash
./bin/servidor -porta 9000 -web :8080     # abra http://localhost:8080
```

A página mostra o que o enunciado pede (RTT, throughput, perdas,
retransmissões e janela atual), medido pelo protocolo e não a configuração:

- RTT: pelos ACKs no download e pelo PING do receptor no upload;
- perdas: pacotes descartados de verdade, contados na saída e na entrada
  (com o emulador ligado); sem emulador, estimadas pelas retransmissões;
- janela atual: no download, pacotes em voo / limite (menor valor entre a
  janela do servidor e a anunciada pelo cliente); no upload, a janela que o
  servidor anuncia e os pacotes guardados fora de ordem.

Também mostra os clientes logados (Connection ID, endereço e RTT medido) e
as últimas 20 transferências.
Fica em `servidor/dashboard.go`: o servidor guarda o estado numa variável
protegida por mutex e a página busca `/dados` (JSON) a cada segundo.
Sem `-web`, nada muda.

## Connection ID e migração de conexão (como no QUIC)

No login, o servidor sorteia um **Connection ID** de 32 bits e devolve no
LOGIN_OK. O cliente coloca esse ID em todo pacote, e o servidor reconhece o
cliente pelo ID, não pelo `ip:porta`. Assim o cliente pode trocar de porta ou
de IP (NAT que expirou a entrada, Wi-Fi -> 4G) sem perder o login nem a
transferência em andamento:

- entre comandos: o servidor vê o mesmo ID vindo de outro endereço, registra
  `cliente migrou: A -> B` e passa a responder no endereço novo;
- no meio de uma transferência: o emissor segue o endereço de onde vêm os ACKs
  com o ID certo (`Conexão XXXX migrou: A -> B`). O receptor repete o último
  ACK a cada 200 ms parado, então o emissor sempre descobre o endereço novo.

Para demonstrar:

- comando `migrar` no cliente: fecha o socket e abre outro (porta nova);
- NAT de teste, que troca a porta externa a cada N segundos no meio de um
  download (fica em `experimentos/nat`, fora do repositório):
  ```bash
  ./bin/servidor -porta 9000 -rtt 40ms -janela 256
  go run ./experimentos/nat -escuta :9100 -servidor 127.0.0.1:9000 -trocar 1s
  ./bin/cliente -servidores 127.0.0.1:9100     # cliente passa pelo "NAT"
  ```

## Limitações
- O servidor atende um cliente por vez. Quem chegar durante uma
  transferência recebe "servidor ocupado".
- O arquivo inteiro é carregado na memória (suficiente para arquivos de
  algumas centenas de MB).
- A janela tem tamanho fixo (não há controle de congestionamento).
- A senha trafega sem criptografia.
- O Connection ID também viaja em texto puro: quem capturar o tráfego pode
  copiá-lo (no QUIC isso não acontece porque o pacote é criptografado).
