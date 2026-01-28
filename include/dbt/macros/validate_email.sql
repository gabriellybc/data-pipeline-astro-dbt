{#
  Macro: validate_email
  Descrição: Valida formato de email usando regex e retorna NULL se inválido
  
  Argumentos:
    - email_column: Coluna ou expressão contendo o email a ser validado
  
  Retorna: Email validado em minúscula ou NULL
  
  Regras de validação:
    1. Retorna NULL se email é NULL ou vazio
    2. Valida formato: local@dominio.tld
    3. Aceita: letras, números, ._%+- no local
    4. Aceita: letras, números, .- no domínio
    5. TLD deve ter 2+ caracteres
    6. Converte para minúscula e remove espaços
  
  Exemplos: validate_email('email'), validate_email("user_json->>'email'")
  
  Input → Output:
    'User@Example.COM' → 'user@example.com'
    'invalid@' → NULL
#}

{% macro validate_email(email_column) %}
    case
        when {{ email_column }} is null or trim({{ email_column }}) = '' then null
        when {{ email_column }} !~ '^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$' then null
        else lower(trim({{ email_column }}))
    end
{% endmacro %}