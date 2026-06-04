// ============================================================
//  SERVIÇO DE INTEGRAÇÃO — iFood API
//  OAuth 2.0 (fluxo distribuído) + Polling de eventos
//  Sincronização automática com Supabase
//
//  Pré-requisitos:
//    npm install @supabase/supabase-js node-cron dotenv
// ============================================================

import { createClient } from '@supabase/supabase-js';
import cron from 'node-cron';
import 'dotenv/config';

// ------------------------------------------------------------
// CONFIGURAÇÃO — preencha no seu .env
// ------------------------------------------------------------
const IFOOD_BASE_URL   = 'https://merchant-api.ifood.com.br';
const IFOOD_AUTH_URL   = 'https://merchant-api.ifood.com.br/authentication/v1.0';

const config = {
  clientId:       process.env.IFOOD_CLIENT_ID,
  clientSecret:   process.env.IFOOD_CLIENT_SECRET,
  restauranteId:  process.env.IFOOD_MERCHANT_ID,   // ID da loja no iFood
  supabaseUrl:    process.env.SUPABASE_URL,
  supabaseKey:    process.env.SUPABASE_SERVICE_KEY, // service_role key (backend only)
};

const supabase = createClient(config.supabaseUrl, config.supabaseKey);


// ============================================================
// 1. AUTENTICAÇÃO OAUTH 2.0
//    Fluxo distribuído — token renovado automaticamente
// ============================================================
let _token = null;
let _tokenExpiry = null;

/**
 * Retorna um token de acesso válido.
 * Renova automaticamente quando está próximo de expirar.
 */
export async function getToken() {
  const agora = Date.now();

  // Reutiliza token se ainda válido (com margem de 2 minutos)
  if (_token && _tokenExpiry && agora < _tokenExpiry - 120_000) {
    return _token;
  }

  console.log('[iFood] Renovando token de acesso...');

  const res = await fetch(`${IFOOD_AUTH_URL}/oauth/token`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
    body: new URLSearchParams({
      grantType:    'client_credentials',
      clientId:     config.clientId,
      clientSecret: config.clientSecret,
    }),
  });

  if (!res.ok) {
    const err = await res.text();
    throw new Error(`[iFood] Falha na autenticação: ${res.status} — ${err}`);
  }

  const data = await res.json();
  _token       = data.accessToken;
  _tokenExpiry = agora + data.expiresIn * 1000;

  console.log('[iFood] Token renovado. Expira em:', new Date(_tokenExpiry).toLocaleTimeString('pt-BR'));
  return _token;
}

/**
 * Helper para requisições autenticadas à API do iFood
 */
async function ifoodFetch(path, options = {}) {
  const token = await getToken();
  const res = await fetch(`${IFOOD_BASE_URL}${path}`, {
    ...options,
    headers: {
      Authorization: `Bearer ${token}`,
      'Content-Type': 'application/json',
      ...options.headers,
    },
  });

  if (res.status === 401) {
    // Força renovação do token e tenta uma vez mais
    _token = null;
    return ifoodFetch(path, options);
  }

  if (!res.ok) {
    const err = await res.text();
    throw new Error(`[iFood] ${options.method || 'GET'} ${path} → ${res.status}: ${err}`);
  }

  return res.json().catch(() => null);
}


// ============================================================
// 2. POLLING DE EVENTOS
//    iFood recomenda: consultar a cada 30 segundos
//    Tipos: PLACED (novo pedido), CANCELLED, ORDER_STATUS_CHANGED
// ============================================================

/**
 * Busca eventos pendentes na fila do iFood
 */
async function buscarEventos() {
  return ifoodFetch(`/order/v1.0/events:polling?merchantId=${config.restauranteId}`);
}

/**
 * Confirma ao iFood que os eventos foram processados
 */
async function confirmarEventos(eventIds) {
  if (!eventIds?.length) return;

  await ifoodFetch('/order/v1.0/events/acknowledgment', {
    method: 'POST',
    body: JSON.stringify(eventIds.map(id => ({ id }))),
  });
}

/**
 * Busca os detalhes completos de um pedido
 */
async function buscarDetalhesPedido(orderId) {
  return ifoodFetch(`/order/v1.0/orders/${orderId}`);
}


// ============================================================
// 3. MAPEAMENTO — iFood → Supabase
//    Converte o formato da API do iFood para o schema do banco
// ============================================================

/**
 * Converte um pedido da API do iFood para o formato do Supabase
 */
function mapearPedido(pedidoIfood, plataformaId) {
  const total        = pedidoIfood.totalPrice ?? 0;
  const taxaEntrega  = pedidoIfood.delivery?.deliveryFee ?? 0;
  const desconto     = pedidoIfood.benefits?.reduce((sum, b) => sum + (b.value ?? 0), 0) ?? 0;

  return {
    restaurante_id:    config.restauranteId,  // UUID interno do Supabase
    plataforma_id:     plataformaId,
    pedido_externo_id: pedidoIfood.id,
    plataforma_nome:   'iFood',
    valor_bruto:       parseFloat(total.toFixed(2)),
    taxa_entrega:      parseFloat(taxaEntrega.toFixed(2)),
    desconto_cupom:    parseFloat(desconto.toFixed(2)),
    // comissao_valor e valor_liquido calculados pelo trigger do banco
    pedido_em:         pedidoIfood.createdAt,
    status:            mapearStatus(pedidoIfood.fullCode),
    campanha_id:       null, // pode ser enriquecido depois
  };
}

function mapearStatus(fullCode) {
  const map = {
    PLACED:     'entregue',
    CONCLUDED:  'entregue',
    CANCELLED:  'cancelado',
    CONSUMER_CANCELLED: 'cancelado',
  };
  return map[fullCode] ?? 'entregue';
}


// ============================================================
// 4. SINCRONIZAÇÃO COM SUPABASE
// ============================================================

/**
 * Retorna o UUID interno da plataforma iFood no banco
 */
async function getPlataformaId() {
  const { data, error } = await supabase
    .from('plataformas')
    .select('id')
    .eq('nome', 'iFood')
    .single();

  if (error) throw new Error(`[Supabase] Plataforma não encontrada: ${error.message}`);
  return data.id;
}

/**
 * Insere ou atualiza um pedido no Supabase (upsert por pedido_externo_id)
 */
async function salvarPedido(pedido) {
  const { error } = await supabase
    .from('pedidos')
    .upsert(pedido, { onConflict: 'pedido_externo_id' });

  if (error) {
    console.error('[Supabase] Erro ao salvar pedido:', error.message);
    throw error;
  }
}

/**
 * Registra início/fim de sincronização no log
 */
async function logSync({ status, registros, erro }) {
  const { data: plat } = await supabase
    .from('plataformas').select('id').eq('nome', 'iFood').single();

  await supabase.from('sync_log').insert({
    restaurante_id: config.restauranteId,
    plataforma_id:  plat?.id,
    status,
    registros_sync: registros ?? 0,
    mensagem_erro:  erro ?? null,
    fim_em:         new Date().toISOString(),
  });
}


// ============================================================
// 5. CICLO PRINCIPAL DE SINCRONIZAÇÃO
// ============================================================

/**
 * Executa um ciclo completo:
 *   1. Busca eventos pendentes no iFood
 *   2. Para cada pedido novo/atualizado, busca detalhes
 *   3. Salva no Supabase
 *   4. Confirma recebimento ao iFood
 */
export async function sincronizar() {
  console.log('[Sync] Iniciando ciclo —', new Date().toLocaleTimeString('pt-BR'));

  let eventos = [];
  let syncCount = 0;

  try {
    eventos = await buscarEventos() ?? [];

    if (!eventos.length) {
      console.log('[Sync] Nenhum evento novo.');
      return;
    }

    console.log(`[Sync] ${eventos.length} evento(s) recebido(s).`);

    const plataformaId = await getPlataformaId();

    for (const evento of eventos) {
      try {
        // Só processa eventos de pedido (ignora outros tipos)
        if (!['PLACED', 'CONCLUDED', 'CANCELLED', 'CONSUMER_CANCELLED'].includes(evento.fullCode)) {
          continue;
        }

        const detalhes = await buscarDetalhesPedido(evento.orderId);
        const pedido   = mapearPedido(detalhes, plataformaId);
        await salvarPedido(pedido);
        syncCount++;

        console.log(`  ✓ Pedido ${evento.orderId} salvo (${pedido.status})`);
      } catch (err) {
        console.error(`  ✗ Erro no pedido ${evento.orderId}:`, err.message);
      }
    }

    // Confirma TODOS os eventos ao iFood (mesmo os com erro)
    await confirmarEventos(eventos.map(e => e.id));

    await logSync({ status: 'sucesso', registros: syncCount });
    console.log(`[Sync] Ciclo concluído. ${syncCount} pedido(s) sincronizado(s).`);

  } catch (err) {
    console.error('[Sync] Erro crítico:', err.message);
    await logSync({ status: 'erro', registros: syncCount, erro: err.message }).catch(() => {});
  }
}


// ============================================================
// 6. AGENDAMENTO AUTOMÁTICO (node-cron)
//    - A cada 30 segundos: polling de eventos
//    - A cada 1 hora:      renova token preventivamente
// ============================================================
export function iniciarScheduler() {
  console.log('[Scheduler] Iniciado. Polling a cada 30 segundos.');

  // Polling de pedidos a cada 30s
  cron.schedule('*/30 * * * * *', async () => {
    await sincronizar().catch(err =>
      console.error('[Scheduler] Erro no ciclo:', err.message)
    );
  });

  // Renovação preventiva do token a cada 55 minutos
  cron.schedule('*/55 * * * *', async () => {
    _token = null;
    await getToken().catch(err =>
      console.error('[Scheduler] Erro ao renovar token:', err.message)
    );
  });
}


// ============================================================
// 7. INICIALIZAÇÃO
// ============================================================
if (process.env.RUN_SCHEDULER === 'true') {
  getToken()
    .then(() => iniciarScheduler())
    .catch(err => {
      console.error('[Init] Falha ao iniciar:', err.message);
      process.exit(1);
    });
}
