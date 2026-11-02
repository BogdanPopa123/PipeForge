.PHONY: install test demo report clean

install:        ## create the virtualenv and install everything
	python3 -m venv .venv && .venv/bin/pip install -q -U pip && .venv/bin/pip install -q -e ".[dev]"

test:           ## run the test suite
	.venv/bin/pytest tests

demo:           ## generate dirty data, run the e-commerce pipeline, write report.html, show status
	cd examples/ecommerce && ../../.venv/bin/pf gen-data -o data --rows 50000 && ../../.venv/bin/pf run pipeline.yml \
	  && ../../.venv/bin/pf report pipeline.yml -o report.html && ../../.venv/bin/pf status

report:         ## open the HTML report of the last run
	open examples/ecommerce/report.html

clean:          ## remove the generated data, lake and state of the example
	rm -rf examples/*/lake examples/*/.pipeforge examples/*/exports examples/*/data examples/*/report.html
