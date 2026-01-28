{#
  Macro: get_day_of_week_pt
  Descrição: Retorna o nome do dia da semana em português brasileiro
  
  Argumentos:
    - date_column: Coluna ou expressão contendo a data
  
  Retorna: Nome do dia em português (lowercase)
  
  Mapeamento DOW: 1=domingo, 2=segunda-feira, ..., 7=sábado
  Exemplos: get_day_of_week_pt('date_day')
#}

{% macro get_day_of_week_pt(date_column) %}
    CASE extract(dow from date_day)
        WHEN 1 THEN 'domingo'
        WHEN 2 THEN 'segunda-feira'
        WHEN 3 THEN 'terça-feira'
        WHEN 4 THEN 'quarta-feira'
        WHEN 5 THEN 'quinta-feira'
        WHEN 6 THEN 'sexta-feira'
        WHEN 7 THEN 'sábado'
    END
{% endmacro %}