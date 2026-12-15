.PHONY: install test demo report stream-demo dashboard api bench docker-build clean

install:        ## create the virtualenv and install everything
	python3 -m venv .venv && .venv/bin/pip install -q -U pip && .venv/bin/pip install -q -e ".[all]"

test:           ## run the test suite
	.venv/bin/pytest tests

demo:           ## batch demo: generate data, run the e-commerce pipeline, write report.html
	cd examples/ecommerce && ../../.venv/bin/pf gen-data -o data --rows 50000 && ../../.venv/bin/pf run pipeline.yml \
	  && ../../.venv/bin/pf report pipeline.yml -o report.html && ../../.venv/bin/pf status

report:         ## open the HTML report of the last e-commerce run
	open examples/ecommerce/report.html

stream-demo:    ## streaming demo: produce 20k click events and process them
	cd examples/clickstream && ../../.venv/bin/pf produce --topic clicks --total 20000 \
	  && ../../.venv/bin/pf stream stream.yml --idle-exit --drain && ../../.venv/bin/pf run sessions.yml

dashboard:      ## open the dashboard on the e-commerce example
	.venv/bin/pf dashboard --project examples/ecommerce

api:            ## start the REST API on the e-commerce example
	.venv/bin/pf serve --project examples/ecommerce

bench:          ## scalability benchmark -> benchmarks/RESULTS.md
	.venv/bin/python benchmarks/bench.py --rows 100000 1000000 5000000

docker-build:
	docker compose build pipeforge

clean:          ## remove generated lakes, state and models of the examples
	rm -rf examples/*/lake examples/*/.pipeforge examples/*/models examples/*/exports examples/*/data examples/*/report.html
