#ifndef __KERNEL_PIPE_H
#define __KERNEL_PIPE_H

#include "tinyos.h"
#include "kernel_dev.h"

#define PIPE_BUFFER_SIZE 100000

//definitions of pipe read/write/close and initialize funtions
int pipe_write(void* pipecb_t, const char *buf, unsigned int n);
int pipe_read(void* pipecb_t, char *buf, unsigned int n);
int pipe_writer_close(void* _pipecb);
int pipe_reader_close(void* _pipecb);
pipe_cb* initialize_pipe();


typedef struct pipe_control_block {
  
  FCB *reader, *writer;

  pipe_t* pipe;

  CondVar has_space, has_data; /*for blocking writer if there is no space available/
  								blocking reader until data are available*/

  int w_position, r_position;  /*write, read position in buffer*/

  unsigned int buffer_length;	/*how many positions of the buffer are full*/

  char BUFFER[PIPE_BUFFER_SIZE];  /*bounded (cyclic) byte buffer*/

} pipe_cb;



#endif
