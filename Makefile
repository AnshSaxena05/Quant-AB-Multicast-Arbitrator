JAVAC := javac
JAVA  := java
SRC   := $(shell find src/main/java -name '*.java')
TESTS := $(shell find src/test/java -name '*.java')

all: test bench

compile:
	mkdir -p out
	$(JAVAC) -d out $(SRC) $(TESTS)

test: compile
	$(JAVA) -cp out com.quant.hft.TestSuite

bench: compile
	$(JAVA) -Xms512m -Xmx512m -XX:+AlwaysPreTouch -cp out com.quant.hft.bench.TickToTradeBenchmark

clean:
	rm -rf out

.PHONY: all compile test bench clean
