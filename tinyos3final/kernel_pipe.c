
#include "tinyos.h"
#include "kernel_streams.h"
#include "kernel_proc.h"
#include "kernel_cc.h"
#include "kernel_sched.h"
#include "kernel_pipe.h"

/*reader_file_ops performs only pipe_read and pipe_reader_close*/
static file_ops reader_file_ops = {
	.Open = NULL,
	.Read = pipe_read,
	.Write = NULL,
	.Close = pipe_reader_close
};

/*writer_file_ops performs only pipe_write and pipe_writer_close*/
static file_ops writer_file_ops = {
	.Open = NULL,
	.Read = NULL,
	.Write = pipe_write,
	.Close = pipe_writer_close
};


/*malloc and initialization of the new pipe*/
pipe_cb* initialize_pipe(){

	pipe_cb* pipe = (pipe_cb*)xmalloc(sizeof(pipe_cb));
	
	pipe->has_data = COND_INIT;
	pipe->has_space = COND_INIT;
	pipe->r_position = pipe->w_position = 0;
	pipe->buffer_length = 0;	//0 positions are taken

	return pipe;	
}


/*pipe system call*/
int sys_Pipe(pipe_t* pipe)
{
	/*create 2 fcbs and fids one for the reader and one for the writer*/
	FCB *fcbs[2];
	Fid_t fids[2];

	/*reserve space for 2 FCB's*/
	int retval = FCB_reserve(2,fids,fcbs);

    if(retval == 0){	/*if allocation didn't succeed*/
		return -1;	//failure
	}

	/*initialization of the new pipe*/
	pipe_cb* new_pipe = initialize_pipe();

	if(new_pipe == NULL){
		return -1;	//failure
	}

	/*the first fcb and fid is for the reading operation*/
	new_pipe->pipe = pipe;
	new_pipe->reader = fcbs[0];
	new_pipe->pipe->read = fids[0];
	fcbs[0]->streamobj = new_pipe;
	fcbs[0]->streamfunc = &reader_file_ops;

	/*the second fcb and fid is for the writing operation*/
	new_pipe->writer = fcbs[1];
	new_pipe->pipe->write = fids[1];
	fcbs[1]->streamobj = new_pipe;
	fcbs[1]->streamfunc = &writer_file_ops;

	return 0;
}



/** 
  Read bytes from a pipe. 

   The buffer and n arguments are a buffer into which 
   input data can be placed and the size of that buffer. 

   As its function result, the Read function should return the number 
   of bytes copied into the buffer (success), or -1 on error(failure). 
 */
int pipe_read(void* pipecb_t, char* buf, unsigned int n){
	
	pipe_cb* pipe = (pipe_cb*)pipecb_t;	//casting

	if(pipe == NULL || pipe->reader == NULL){
		return -1;	//failure (there is no pipe or the reader is null)
	}

	/*checking if we are in the ending of the file (read_pos == write_pos)*/
	if(pipe->writer == NULL && pipe->r_position == pipe->w_position){
		return 0; //0 because we are in the end of file
	}


	/*i represents the number of bytes copied into the buffer*/
	int i = 0;

	/*loop to read all the n bytes*/
	for(i=0; i<n; i++){

		while(pipe->writer != NULL && pipe->buffer_length == 0){
			kernel_wait(&pipe->has_data,SCHED_PIPE);
		}

	 	if(pipe->writer == NULL && pipe->buffer_length == 0){
			return i;	//success
		}
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      
		/*read from r_position of the pipe buffer*/
		buf[i] = pipe->BUFFER[pipe->r_position];


		pipe->buffer_length--;

		/*move the reading position*/
		pipe->r_position++;

		/*check if the reading position has reached the end of the buffer*/
		if(pipe->r_position == PIPE_BUFFER_SIZE){
			pipe->r_position = 0;
		}

		
	}

	/*notify the waiters*/
	kernel_broadcast(&pipe->has_space);
	return i;	//success

}


/** Write bytes to a pipe.

   buf and n arguments are a buffer into which 
   input data can be placed and the  size of that buffer. 

   Return the number of bytes copied into the buffer (success), 
   or -1 on error (failure). 
 */
int pipe_write(void* pipecb_t, const char* buf, unsigned int n){

	pipe_cb* pipe = (pipe_cb*)pipecb_t;	//casting
	

	if(pipe == NULL || pipe->writer == NULL || pipe->reader == NULL){
		return -1;	//failure (there is no pipe or the reader/writer is null)
	}

	/*i represents the number of bytes copied into the buffer*/
	int i = 0;

	/*loop to write all the n bytes*/
	for(i=0; i<n; i++){

		
		while(pipe->reader != NULL && pipe->buffer_length == PIPE_BUFFER_SIZE){
			kernel_wait(&pipe->has_space,SCHED_PIPE);
		}

		if(pipe->writer == NULL || pipe->reader == NULL){
			return -1;	//failure
		}	

	 	if(pipe->reader == NULL && pipe->buffer_length == PIPE_BUFFER_SIZE){
			return i;	//success 
		}
		
		/*write the information from BUFFER to buf*/
		pipe->BUFFER[pipe->w_position] = buf[i];

		pipe->buffer_length++;

		/*move the writing position*/
		pipe->w_position ++;

		/*check if the writing position has reached the end of the buffer*/
		if(pipe->w_position == PIPE_BUFFER_SIZE){
			pipe->w_position = 0;
		}

	}
	
	/*notify the waiters*/
	kernel_broadcast(&pipe->has_data);
	return i;	//success
}



/** Close a reader pipe.
   
  @param the pipe control block
  @return  This call returns 0 on success and -1 on failure.
  
 */
int pipe_reader_close(void* _pipecb){

	pipe_cb* pipe = (pipe_cb*)_pipecb;	//casting

	if(pipe == NULL || pipe->reader == NULL){
		return -1;	//there is no pipe or the reader is null
								//failure
	}
	
	pipe->reader = NULL;	//make the pipe reader null 

	return 0;	//success
}


/** Close a writer pipe.
   
  @param the pipe control block
  @return  This call returns 0 on success and -1 on failure.
  
 */
int pipe_writer_close(void* _pipecb){

	pipe_cb* pipe = (pipe_cb*)_pipecb; //casting
	
	if(pipe == NULL || pipe->writer == NULL){
		return -1;	//there is no pipe or the writer is null
								//failure
	}

	pipe->writer = NULL;	//make the pipe writer null 

	if(pipe->reader != NULL){
		kernel_broadcast(&pipe->has_data); /*notify the waiters*/
	}
	
	return 0;	//success
}