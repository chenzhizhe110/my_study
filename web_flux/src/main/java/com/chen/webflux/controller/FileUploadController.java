package com.chen.webflux.controller;

import io.minio.MinioClient;
import io.minio.ObjectWriteResponse;
import io.minio.PutObjectArgs;
import io.minio.RemoveObjectArgs;
import io.minio.errors.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestPart;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.multipart.MultipartFile;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import org.springframework.http.codec.multipart.FilePart;
import reactor.core.scheduler.Schedulers;

import java.io.ByteArrayInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.security.InvalidKeyException;
import java.security.NoSuchAlgorithmException;
import java.util.Enumeration;
import java.util.concurrent.ConcurrentHashMap;


@RestController
public class FileUploadController {

    @Autowired
   private   MinioClient minioClient;

    @GetMapping("/hello_word")
    public Mono<String> helloWord(){
        return  Mono.just("Hello Word");

    }
    @PostMapping("upload_file")
    public Mono<String> upLoadFileRelease(@RequestPart("file")FilePart file){
        // 上传文件到MinIO
        Mono<String> minIo = uploadFileToMinIo(file);
        // 如果 minIo 执行失败或者出现异常,则调用上传文件到本地的方法,否则直接返回
        return minIo.onErrorResume(throwable -> {
            // 当MinIO上传失败时，执行本地上传逻辑
            return uploadFileToLocal(file);
        });
    }

    @GetMapping("delete_file")
    public Mono<String> deleteFile(String fileName){
        try {
            minioClient.removeObject(RemoveObjectArgs.builder()
                    .bucket("study-aissistant")
                    .object(fileName)
                    .build())
            ;
        } catch (Exception e) {
            return Mono.just("删除失败:"+e.getMessage());
        }
        return Mono.just("删除成功");
    }



    public Mono<String> uploadFileToLocal(@RequestPart("file")FilePart file){
        String url="http://127.0.0.1:9198/study-aissistant/"+file.filename();
        return Mono.just(url);
    }

     //采用同步的方法上传文件
    @PostMapping("upload_file_tomcat")
    public Mono<String>  uploadFileTomcat(MultipartFile file) throws Exception {
        ObjectWriteResponse objectWriteResponse = minioClient.putObject(PutObjectArgs.builder()
                .bucket("study-aissistant")
                        .object(file.getName())
                        .stream(file.getInputStream(),file.getSize(),-1)
                .build());
        System.out.println(objectWriteResponse);
        String url="http://127.0.0.1:9198/study-aissistant/"+file.getName();
        return Mono.just(url);
    }

    //key 文件名  value 文件对应的字节流
    private static final ConcurrentHashMap<String,byte[]>  images=new ConcurrentHashMap<>();
    @PostMapping("upload_file_flux")
    public Mono<String> uploadFileFlux(@RequestPart("file")FilePart file) {
        String fileName = file.filename();
        return DataBufferUtils.join(file.content())
                .publishOn(Schedulers.boundedElastic())
                .flatMap(dataBuffer -> {
                    try (InputStream inputStream = dataBuffer.asInputStream(true)) {
                        ObjectWriteResponse response = minioClient.putObject(
                                PutObjectArgs.builder()
                                        .bucket("study-aissistant")
                                        .object(fileName)
                                        .stream(inputStream, dataBuffer.readableByteCount(), -1)
                                        .build()
                        );
                        String url = "http://119.29.153.173:9198/study-aissistant/" + fileName;
                        System.out.println(response);
                        return Mono.just(url);
                    } catch (Exception e) {
                        return Mono.error(e);
                    }
                });
    }

    @PostMapping("upload_file_flux_cache")
    public Mono<String> uploadFileFluxCache(@RequestPart("file") FilePart file) {
        String fileName = file.filename();

        return DataBufferUtils.join(file.content())
                .publishOn(Schedulers.boundedElastic())
                .flatMap(dataBuffer -> {
                    try (InputStream inputStream = dataBuffer.asInputStream(true)) {
                        // 1. 读取字节流到字节数组
                        byte[] fileBytes = dataBuffer.asInputStream(true).readAllBytes();

                        // 2. 将字节流存入ConcurrentHashMap
                        images.put(fileName, fileBytes);

                        // 3. 保持原有的MinIO上传逻辑
                        ObjectWriteResponse response = minioClient.putObject(
                                PutObjectArgs.builder()
                                        .bucket("study-aissistant")
                                        .object(fileName)
                                        .stream(inputStream, dataBuffer.readableByteCount(), -1)
                                        .build()
                        );

                        String url = "http://119.29.153.173:9198/study-aissistant/" + fileName;
                        System.out.println("MinIO上传成功: " + response);
                        System.out.println("文件已存入内存Map，文件名: " + fileName + "，文件大小: " + fileBytes.length + " bytes");

                        return Mono.just(url);
                    } catch (Exception e) {
                        System.err.println("文件处理失败: " + e.getMessage());
                        return Mono.error(e);
                    }
                });
    }

    @PostMapping("upload_file_minio")
    public Mono<String> uploadFileToMinIo(@RequestPart("file") FilePart file) {
        String fileName = file.filename();
        return DataBufferUtils.join(file.content())
                .flatMap(dataBuffer -> {
                    // 非阻塞方式读取字节流
                    Flux<DataBuffer> fluxBuffer = Flux.just(dataBuffer);
                    return DataBufferUtils.join(fluxBuffer)
                            .map(joinedBuffer -> {
                                byte[] bytes = new byte[joinedBuffer.readableByteCount()];
                                joinedBuffer.read(bytes);  // 非阻塞读取
                                return bytes;
                            })
                            .flatMap(fileBytes -> {
                                // 存储到ConcurrentHashMap
                                images.put(fileName, fileBytes);

                                // 创建非阻塞输入流
                                // MinIO上传
                                try(ByteArrayInputStream inputStream = new ByteArrayInputStream(fileBytes)) {
                                    ObjectWriteResponse response = minioClient.putObject(
                                            PutObjectArgs.builder()
                                                    .bucket("study-aissistant")
                                                    .object(fileName)
                                                    .stream(inputStream, fileBytes.length, -1)
                                                    .build()
                                    );
                                    String url = "http://119.29.153.173:9198/study-aissistant/" + fileName;
                                    return Mono.just(url);
                                } catch (Exception e) {
                                    return Mono.error(e);
                                }
                            });
                })
                .subscribeOn(Schedulers.boundedElastic());  // 指定弹性线程池
    }


    @GetMapping("save_image")
    public void   save_image(){

        for(String file:images.keySet()){
            saveImageToLocal(file,"F:\\Download");
        }


    }
    //保存图片到本地文件
    public static void saveImageToLocal(String fileName, String localPath) {
        try {
            // 从ConcurrentHashMap获取字节流
            byte[] imageBytes = images.get(fileName);
            if (imageBytes == null) {
                System.err.println("文件不存在: " + fileName);
                return;
            }

            // 保存到本地文件
            String filePath = localPath + "\\" + fileName;
            try (FileOutputStream fos = new FileOutputStream(filePath)) {
                fos.write(imageBytes);
                fos.flush();
                System.out.println("图片已保存到: " + filePath);
            }
        } catch (IOException e) {
            System.err.println("保存图片失败: " + e.getMessage());
        }
    }



}
