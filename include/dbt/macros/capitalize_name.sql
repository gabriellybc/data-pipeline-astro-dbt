{#
  Macro: capitalize_name
  Descrição: Capitaliza nomes próprios (primeira letra maiúscula, restante minúscula)
  
  Argumentos:
    - name_column: Coluna ou expressão contendo o nome a ser capitalizado
  
  Retorna: String capitalizada
  
  Comportamento:
    1. TRIM - Remove espaços extras
    2. LOWER - Converte tudo para minúscula
    3. INITCAP - Capitaliza primeira letra de cada palavra
  
  Exemplos de uso:
    - capitalize_name('first_name')
    - capitalize_name("user_json->>'city'")
  
  Input → Output:
    - 'JOHN DOE' → 'John Doe'
    - 'mary jane' → 'Mary Jane'
    - '  alice  ' → 'Alice'
#}

{% macro capitalize_name(name_column) %}
    initcap(lower(trim({{ name_column }})))
{% endmacro %}