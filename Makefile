.PHONY: up down reset full incremental test status db-check

up:
	docker-compose up -d
	@echo ""
	@echo "Services ready:"
	@echo "  PostgreSQL: localhost:5432 (source_db / migration_user / migration_pass)"
	@echo "  Spark UI:   http://localhost:4040  (while pipeline is running)"
	@echo ""
	@echo "Next: make full"

down:
	docker-compose down

reset:
	docker-compose down -v
	docker-compose up -d

full:
	docker exec migration-spark python /opt/app/src/pipeline.py --mode full_load

incremental:
	docker exec migration-spark python /opt/app/src/pipeline.py --mode incremental

table:
	docker exec migration-spark python /opt/app/src/pipeline.py --mode full_load --table $(TABLE)

test:
	pip install -r requirements.txt --quiet
	pytest tests/ -v --tb=short

status:
	docker-compose ps
	@echo ""
	@docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}"

db-check:
	docker exec migration-postgres psql -U migration_user -d source_db -c \
		"SELECT 'customers' AS tbl, COUNT(*) FROM customers UNION ALL \
		 SELECT 'accounts',  COUNT(*) FROM accounts UNION ALL \
		 SELECT 'transactions', COUNT(*) FROM transactions;"

install:
	pip install -r requirements.txt
