rw: rw.cpp control_atomico_rw.cpp control_atomico_rw.hpp control_rw.hpp
	g++ -std=c++17 -O2 -Wall -Wextra -pthread rw.cpp control_atomico_rw.cpp -o rw

clean:
	rm -f rw
