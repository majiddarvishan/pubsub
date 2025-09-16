mkdir build && cd build
cmake ..
make -j


./server 5555 &    # server instance 1
./server 5556 &    # server instance 2

./client

