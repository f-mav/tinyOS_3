
#include "tinyos.h"
#include "kernel_streams.h"
#include "kernel_proc.h"
#include "kernel_cc.h"
#include "kernel_sched.h"
#include "kernel_pipe.h"
#include "kernel_socket.h"

/*sockets perform read. write an close operations*/
static file_ops socket_file_ops = {
	.Open = NULL,
	.Read = socket_read,
	.Write = socket_write,
	.Close = socket_close
};

//port map initialization
SCB* PORT_MAP[MAX_PORT +1] = {NULL};



/* READ - WRITE - CLOSE operations for sockets */

int socket_write(void* socketcb_t, const char *buf, unsigned int size){

	SCB* socket = (SCB*)socketcb_t;	//casting

	if(socket != NULL && socket->type == SOCKET_PEER && socket->peer_s.write_pipe != NULL){
		return pipe_write(socket->peer_s.write_pipe, buf, size);
		/*only write to pipe when the socket is peer and the write pipe is not NULL */
	}
	else
		return -1; //failure

}


int socket_read(void* socketcb_t, char *buf, unsigned int size){

	SCB* socket = (SCB*)socketcb_t; //casting

	if(socket != NULL && socket->type == SOCKET_PEER && socket->peer_s.read_pipe != NULL){
		return pipe_read(socket->peer_s.read_pipe, buf, size);
		/*only read from pipe when the socket is peer and the read pipe is not NULL */
	}
	else
		return -1; //failure
}



int socket_close(void* _socketcb){

	/*check if NULL*/
	if(_socketcb == NULL)
		return -1;

	SCB* socket = (SCB*)_socketcb; //casting

	/*if the socket is null or its type == UNBOUND -> failure*/
	if(socket == NULL || socket->type == SOCKET_UNBOUND){
		return -1;
	}

	/*if socket type == PEER*/
	if(socket->type == SOCKET_PEER){

		/*only read and write from/to pipe when the socket is peer*/
		int reader_close = pipe_reader_close(socket->peer_s.read_pipe);
		int writer_close = pipe_writer_close(socket->peer_s.write_pipe);

		/*free the socket and set it to NULL*/
		free(socket);
		socket = NULL;
		
		/*reader,writer_close return 0 when they have succeded*/
		if(reader_close != 0 || writer_close != 0)
			return -1;	//failure
			
		return 0;	//success

		}

	/*if socket type == LISTENER*/
	if(socket->type == SOCKET_LISTENER){
		PORT_MAP[socket->port] = NULL;

		/*wake up the waiters*/
		kernel_broadcast(&socket->listener_s.req_available);

		/*free the socket and set it to NULL*/
		free(socket);
		socket = NULL;
		return 0;	//success
	}

		return -1;	//failure
}


/* SYSCALL for sockets */

/**
	@brief Return a new socket bound on a port.

	This function returns a file descriptor for a new
	socket object.	If the @c port argument is NOPORT, then the 
	socket will not be bound to a port. Else, the socket
	will be bound to the specified port. 

	@param port the port the new socket will be bound to
	@returns a file id for the new socket, or NOFILE on error. Possible
		reasons for error:
		- the port is illegal
		- the available file ids for the process are exhausted
*/

Fid_t sys_Socket(port_t port){	
	
	/*if port is out of bounds or there is no available fcb -> failure*/
	if(port < NOPORT || port > MAX_PORT){
		return NOFILE;	//failure
	}

	FCB *fcb = NULL;
	Fid_t fid = -1;
	
	/*ckeck for exchausted fid*/
	int retval = FCB_reserve(1,&fid,&fcb);

	if(retval == 0){
		return NOFILE;
	}

	/*allocate space for the sockets*/
	SCB* socket = (SCB*)xmalloc(sizeof(SCB));
	
	/*initialize its attributes*/
	socket->refcount = 1;  
  socket->fcb = fcb;
  socket->type = SOCKET_UNBOUND; 
  
  socket->port = port;
  rlnode_init(&socket->unbound_s.unbound_socket, socket);
  fcb->streamobj = socket;
  fcb->streamfunc = &socket_file_ops;

  return fid;
}


/* LISTEN - ACCEPT - CONNECT - SHUT DOWN */

/**
	@brief Initialize a socket as a listening socket.

	A listening socket is one which can be passed as an argument to
	Accept. Once a socket becomes a listening socket, it is not
	possible to call any other functions on it except Accept, Close
	and Dupipe2().

	The socket must be bound to a port, as a result of calling Socket.
	On each port there must be a unique listening socket (although any number
	of non-listening sockets are allowed).

	@param sock the socket to initialize as a listening socket
	@returns 0 on success, -1 on error. Possible reasons for error:
		- the file id is not legal
		- the socket is not bound to a port
		- the port bound to the socket is occupied by another listener
		- the socket has already been initialized
	@see Socket
 */
int sys_Listen(Fid_t sock)
{	
	/*turns an unbounded socket to a listener socket*/

	/*take the fcb from the sock*/
	FCB* fcb = get_fcb(sock);

	if(fcb == NULL || fcb->streamfunc != &socket_file_ops) {
		return -1;	//failure
	}

	SCB* scb = fcb->streamobj;

	/*do the checkings*/

	/*check if port is out of bounds*/
	if(scb->port <= NOPORT || scb->port > MAX_PORT ){
		return -1;	//failure
	}

	if(PORT_MAP[scb->port] != NULL){
		return -1;	//failure
	}

	/*if the socket type is LISTENER or if its not UNBOUND*/
	if(scb->type != SOCKET_UNBOUND ||  scb->type == SOCKET_LISTENER){
		return -1;	//failure
	}
      

	/*mark it as a listener socket*/
	scb->type = SOCKET_LISTENER;

	/*inilialize the listener socket*/
	rlnode_init(&scb->listener_s.queue,NULL) ;
 	scb->listener_s.req_available = COND_INIT;
 	PORT_MAP[scb->port] = scb;

	return 0;	//success
}


/**
	@brief Wait for a connection.

	With a listening socket as its sole argument, this call will block waiting
	for a single Connect() request on the socket's port. 
	one which can be passed as an argument to Accept. 

	It is possible (and desirable) to re-use the listening socket in multiple successive
	calls to Accept. This is a typical pattern: a thread blocks at Accept in a tight
	loop, where each iteration creates new a connection, 
	and then some thread takes over the connection for communication with the client.

	@param sock the socket to initialize as a listening socket
	@returns a new socket file id on success, NOFILE on error. Possible reasons 
	    for error:
		- the file id is not legal
		- the file id is not initialized by Listen()
		- the available file ids for the process are exhausted
		- while waiting, the listening socket lsock was closed
 */
Fid_t sys_Accept(Fid_t lsock)
{	
	/*get fcb from the fidt*/
	FCB* fcb = get_fcb(lsock);

	/*checkings*/
	if(fcb == NULL || fcb->streamfunc != &socket_file_ops) {
		return NOFILE;	//failure
	}

	SCB* scb = fcb->streamobj;

	if(scb == NULL || scb->type != SOCKET_LISTENER){
		return NOFILE;	//failure
	}

	/*increase refcount of socket*/
	scb->refcount++;

	if(scb->fcb == NULL){
		return NOFILE;	//failure
	}
	
	Fid_t peer2_fid;

	FCB* peer2_fcb;

	/*check for exchausted fid*/
	if(FCB_reserve(1, &peer2_fid, &peer2_fcb) == 0){
		return NOFILE;	//failure
	}else{
		FCB_unreserve(1, &peer2_fid, &peer2_fcb);
	}

	/*wait for request*/
	while(is_rlist_empty(&(scb->listener_s.queue))){
		kernel_wait(&(scb->listener_s.req_available), SCHED_IO);

		if(scb->fcb->streamobj==NULL){
			return NOFILE;	//failure
		}
	}


	/*take the first connection from the queue*/
	rlnode* node = rlist_pop_front(&(scb->listener_s.queue));
	
	/*try to create peer*/
	SCB* peer1 = node->scb;
	c_req* conReq = peer1->conReq;
	
	/*admitted = 1*/
	conReq->admitted = 1;

	peer2_fid = sys_Socket(scb->port);

	peer2_fcb = get_fcb(peer2_fid);

	if(peer2_fcb == NULL || peer2_fcb->streamfunc != &socket_file_ops){
		return NOFILE;	//failure
	}

	SCB* peer2 = peer2_fcb->streamobj; 

	/*set scbs' type as PEER*/
	peer1->type = SOCKET_PEER;
	peer2->type = SOCKET_PEER;

	/*connections and initializations*/
	peer1->peer_s.peer = peer2;
	peer2->peer_s.peer = peer1;

	FCB* pipe_fcb[2];

    pipe_fcb[0] = peer2->fcb;
    pipe_fcb[1] = peer1->fcb;

    pipe_cb* pipe1 = initialize_pipe();

    pipe1->reader = pipe_fcb[0];
    pipe1->writer = pipe_fcb[1];

    peer2->peer_s.read_pipe = pipe1;
    peer1->peer_s.write_pipe = pipe1;

    pipe_cb* pipe2 = initialize_pipe();

    pipe2->reader = pipe_fcb[1];
    pipe2->writer = pipe_fcb[0];

    peer1->peer_s.read_pipe = pipe2;
    peer2->peer_s.write_pipe = pipe2;


	/*signal the Connect side*/
  /*Connect wakes up Accept when requested or when listener is closed*/
	kernel_signal(&peer1->conReq->connected_cv);

	/*refcount--*/
	scb->refcount--;

	return peer2_fid;
}

/**
	@brief Create a connection to a listener at a specific port.

	Given a socket sock and port, this call will attempt to establish
	a connection to a listening socket on that port. If sucessful, the
	sock stream is connected to the new stream created by the listener.

	The two connected sockets communicate by virtue of two pipes of opposite directions, 
	but with one file descriptor servicing both pipes at each end.

	The connect call will block for approximately the specified amount of time.
	The resolution of this timeout is implementation specific, but should be
	in the order of 100's of msec. Therefore, a timeout of at least 500 msec is
	reasonable. If a negative timeout is given, it means, "infinite timeout".

	@params sock the socket to connect to the other end
	@params port the port on which to seek a listening socket
	@params timeout the approximate amount of time to wait for a
	        connection.
	@returns 0 on success and -1 on error. Possible reasons for error:
	   - the file id sock is not legal (i.e., an unconnected, non-listening socket)
	   - the given port is illegal.
	   - the port does not have a listening socket bound to it by Listen.
	   - the timeout has expired without a successful connection.
*/
int sys_Connect(Fid_t sock, port_t port, timeout_t timeout)
{	

	/*check if port is out of bounds*/
	if(port <= NOPORT || port > MAX_PORT){
		return -1;	//failure
	}

	SCB* listener_scb = PORT_MAP[port];

	/*if it is not a listener*/
	if(listener_scb == NULL || listener_scb->type != SOCKET_LISTENER){
		return -1;	//failure
	}

	/*get the fcb*/
	FCB* fcb = get_fcb(sock);

	if(fcb == NULL || fcb->streamfunc != &socket_file_ops) {
		return -1;	//failure
	 }

	/*get the scb*/
	SCB* scb = fcb->streamobj;

	if(scb == NULL || scb->type != SOCKET_UNBOUND){
		return -1;	//failure
	}
	
	/*increase refcount of socket*/
	scb->refcount++;

	/*create request and initialize it*/
	scb->conReq = (c_req*)xmalloc(sizeof(c_req));
	scb->conReq->admitted = 0; //when =1 the request is served  
  scb->conReq->connected_cv = COND_INIT;
  rlnode_init(&scb->conReq->queue_node,scb);  


	/*push request to list of listener for request and send signal to wake up and serve the request*/
	rlist_push_back(&listener_scb->listener_s.queue,&scb->conReq->queue_node);
	kernel_signal(&listener_scb->listener_s.req_available);

	/*wait till request is served OR wake up id the timeout has passed (from wait)*/
	while(scb->conReq->admitted == 0){
		int success = kernel_timedwait(&scb->conReq->connected_cv, SCHED_IO, 1000*timeout); 
        if(success == 0) //time out
            break;

    }
  
  /*refcount--*/
  scb->refcount--;

	if(scb->conReq->admitted == 0) //request wasn't accepted
    return -1;	//failure

  return 0;	//success
}


/**
   @brief Shut down one direction of socket communication.

   With a socket which is connected to another socket, this call will 
   shut down one or the other direction of communication. The shut down
   of a direction has implications similar to those of a pipe's end shutdown.
   More specifically, assume that this end is socket A, connected to socket
   B at the other end. Then,

   - if `ShutDown(A, SHUTDOWN_READ)` is called, any attempt to call `Write(B,...)`
     will fail with a code of -1.
   - if ShutDown(A, SHUTDOWN_WRITE)` is called, any attempt to call `Read(B,...)`
     will first exhaust the buffered data and then will return 0.
   - if ShutDown(A, SHUTDOWN_BOTH)` is called, it is equivalent to shutting down
     both read and write.

   After shutdown of socket A, the corresponding operation `Read(A,...)` or `Write(A,...)`
   will return -1.

   Shutting down multiple times is not an error.
   
   @param sock the file ID of the socket to shut down.
   @param how the type of shutdown requested
   @returns 0 on success and -1 on error. Possible reasons for error:
       - the file id sock is not legal (a connected socket stream).
*/
int sys_ShutDown(Fid_t sock, shutdown_mode how)
{	
	/*we have 3 cases (how)
		SHUTDOWN_READ=1,    
 		SHUTDOWN_WRITE=2,   
  	SHUTDOWN_BOTH=3 
  	*/

	/*get the fcb*/
	FCB* fcb = get_fcb(sock);	//get the fcb of the socket
  	
  /*check for NULL fcb*/
  if(fcb == NULL){
  	return -1;	//failure
  }

  /*get the scb*/
	SCB* scb = fcb->streamobj;

	if(scb == NULL || scb->type != SOCKET_PEER){
		return -1;	//failure
	}


	/*SHUTDOWN_READ (pipe_reader_close)*/
	if(how == SHUTDOWN_READ){
		/*if the reade pipe is not null then close it*/
		if(scb->peer_s.read_pipe != NULL){
		pipe_reader_close(scb->peer_s.read_pipe);
		return 0;	//success
		}
	}

	/*SHUTDOWN_WRITE (pipe_writer_close)*/
	else if(how == SHUTDOWN_WRITE){
		/*if the write pipe is not null then close it*/
		if(scb->peer_s.write_pipe != NULL){
		pipe_writer_close(scb->peer_s.write_pipe);
		return 0;	//success
		}
	}

	/*SHUTDOWN_BOTH (both)*/
	else if(how == SHUTDOWN_BOTH){
		/*if the reade and write pipe is not null then close them*/
		if(scb->peer_s.read_pipe != NULL && scb->peer_s.write_pipe != NULL){
		int succ1 = pipe_reader_close(scb->peer_s.read_pipe);
		int succ2 = pipe_writer_close(scb->peer_s.write_pipe);
		/*if they both exited successfully then return 0*/
		if(succ1 == 0 && succ2 ==0)
			return 0;	//success
		}
	}
	
	
	return -1;	//failure

}

