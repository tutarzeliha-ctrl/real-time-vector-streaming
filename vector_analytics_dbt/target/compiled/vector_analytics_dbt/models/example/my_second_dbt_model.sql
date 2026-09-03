-- Use the `ref` function to select from other models

select *
from "vector_db"."main"."my_first_dbt_model"
where id = 1