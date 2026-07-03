CC=gcc
CFLAGS=-Wall -pthread

TARGET=procx
SRC=procx.c

all: $(TARGET)

$(TARGET): $(SRC)
	$(CC) $(CFLAGS) $(SRC) -o $(TARGET)

clean:
	rm -f $(TARGET) *.o
