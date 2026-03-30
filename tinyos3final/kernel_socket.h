#ifndef __KERNEL_SOCKET_H
#define __KERNEL_SOCKET_H

#include "tinyos.h"
#include "kernel_dev.h"

//definitions of pipe read/write/close funtions
int socket_write(void* socketcb_t, const char *buf, unsigned int size);
int socket_read(void* socketcb_t, char *buf, unsigned int size);
int socket_close(void* _socketcb);

typedef enum {
  SOCKET_LISTENER,
  SOCKET_UNBOUND,
  SOCKET_PEER
} socket_type;


typedef struct listener_s{

  rlnode queue; /*a queue of requests*/
  CondVar req_available;

} listener_socket;


typedef struct unbound_s{

  rlnode unbound_socket;

}unbound_socket;


typedef struct peer_s{
  SCB* peer;
  pipe_cb* write_pipe;  /*for communication*/
  pipe_cb* read_pipe; /*for communication*/

}peer_socket;

typedef struct connection_request{
  /*connection request to a listener socket 
  when the connection occurs, the unbound sockets will become peer sockets */

  int admitted; //flag (when =1 the request is served)  
  SCB* peer;  //pointer to socket (the socket that has requested connection)
  CondVar connected_cv;
  rlnode queue_node;  /*the request is part of a list 
            that is inside the listener socket (rlonode queue)*/
} c_req;

typedef struct socket_control_block {
  
  unsigned int refcount;  /*so that we know when to free a SCB*/

  FCB* fcb;

  socket_type type; /*listener,unbound or peer*/

  port_t port;  

  c_req* conReq;

  union { /*socket types*/
    listener_socket listener_s; 
    unbound_socket unbound_s;
    peer_socket peer_s; /*when connection has been achieved - contibutes to a connection*/
  };
  
} SCB;




#endif
