-- Cria a tabela de clientes
CREATE TABLE clientes (
    id SERIAL PRIMARY KEY,
    primeiro_nome VARCHAR(100) NOT NULL,
    sobrenome VARCHAR(100) NOT NULL,
    email VARCHAR(255) UNIQUE NOT NULL,
    criado_em TIMESTAMP WITH TIME ZONE DEFAULT now()
);

-- Cria a tabela de contas bancárias
CREATE TABLE contas (
    id SERIAL PRIMARY KEY,
    cliente_id INT NOT NULL REFERENCES clientes(id) ON DELETE CASCADE,
    tipo_conta VARCHAR(50) NOT NULL,
    saldo NUMERIC(18,2) NOT NULL DEFAULT 0 CHECK (saldo >= 0),
    moeda CHAR(3) NOT NULL DEFAULT 'BRL',
    criado_em TIMESTAMP WITH TIME ZONE DEFAULT now()
);

-- Cria a tabela de transações financeiras
CREATE TABLE transacoes (
    id BIGSERIAL PRIMARY KEY,
    conta_id INT NOT NULL REFERENCES contas(id) ON DELETE CASCADE,
    tipo_transacao VARCHAR(50) NOT NULL,
    valor NUMERIC(18,2) NOT NULL CHECK (valor > 0),
    conta_relacionada_id INT,
    status VARCHAR(20) NOT NULL DEFAULT 'concluida',
    criado_em TIMESTAMP WITH TIME ZONE DEFAULT now()
);