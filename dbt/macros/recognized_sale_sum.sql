{% macro recognized_sale_sum(column_name, flag_column='is_recognized_sale') -%}
sum(case when {{ flag_column }} then {{ column_name }} else 0 end)
{%- endmacro %}
